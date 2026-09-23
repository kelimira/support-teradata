package minimize_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/minimize"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

const corpusDir = "../../testdata/corpus"

var secret = []byte("0123456789abcdef0123456789abcdef")

func ptr(s string) *string { return &s }

func newMinimizer(t *testing.T, sourceID string) *minimize.Minimizer {
	t.Helper()
	m, err := minimize.New(secret, sourceID)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func loadScenario(t *testing.T, id string) []evidence.Envelope {
	t.Helper()
	f, err := os.Open(filepath.Join(corpusDir, id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	return envelopes
}

// The whole justification for minimising: it must change no decision. Every
// scenario in the corpus is judged twice, on the evidence as streamed and on
// what would actually be stored, and every finding must be identical down to
// its content-derived id.
func TestMinimisationChangesNoFindingAcrossTheCorpus(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Scenarios) == 0 {
		t.Fatal("loaded no scenarios; this test proved nothing")
	}

	// Declared ceilings low enough to be crossed, so the overwrite and copy
	// detectors are exercised and not merely returning "nothing declared".
	cfg := rules.DefaultConfig()
	cfg.SizesAreCounts = true

	for _, sc := range manifest.Scenarios {
		t.Run(sc.ScenarioID, func(t *testing.T) {
			envelopes := loadScenario(t, sc.ScenarioID)

			m := newMinimizer(t, envelopes[0].SourceID)
			minimised := make([]evidence.Envelope, len(envelopes))
			for i, e := range envelopes {
				minimised[i] = m.Envelope(e)
				if err := minimised[i].Validate(); err != nil {
					t.Fatalf("a minimised envelope must still satisfy the evidence contract: %v", err)
				}
			}

			scenarioCfg := cfg
			scenarioCfg.Limits, scenarioCfg.RewriteLimits, scenarioCfg.CopyLimits = map[string]int{}, map[string]int{}, map[string]int{}
			for rel := range sc.Tables {
				scenarioCfg.Limits[rel], scenarioCfg.RewriteLimits[rel], scenarioCfg.CopyLimits[rel] = 100, 100, 100
			}

			window := judge.Window{
				SourceID:    envelopes[0].SourceID,
				SizesBefore: sc.Tables,
				ClosedBy:    "end of input",
			}
			if len(sc.TablesAfter) > 0 {
				window.SizesAfter = mergeSizes(sc.Tables, sc.TablesAfter)
			}

			for name, c := range map[string]rules.Config{"default": cfg, "with ceilings": scenarioCfg} {
				window.Config = c
				window.Envelopes = envelopes
				want := asJSON(t, judge.Findings(window))
				window.Envelopes = minimised
				got := asJSON(t, judge.Findings(window))
				if want != got {
					t.Errorf("config %q: minimisation changed a finding\nwant %s\ngot  %s", name, want, got)
				}
			}
		})
	}
}

// What is stored may contain key columns and nothing else, and no key value
// other than an integer may be stored as itself.
func TestNothingButKeysSurvives(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}

	for _, sc := range manifest.Scenarios {
		envelopes := loadScenario(t, sc.ScenarioID)
		m := newMinimizer(t, envelopes[0].SourceID)
		for _, e := range envelopes {
			for _, c := range m.Envelope(e).Changes {
				if len(c.Old) != 0 {
					t.Errorf("%s: a prior row survived", sc.ScenarioID)
				}
				for col, v := range c.New {
					if _, isKey := c.Key[col]; !isKey {
						t.Errorf("%s: non-key column %q survived", sc.ScenarioID, col)
					}
					assertOpaque(t, v)
				}
				for _, v := range c.Key {
					assertOpaque(t, v)
				}
			}
		}
	}
}

func assertOpaque(t *testing.T, v *string) {
	t.Helper()
	if v == nil {
		return
	}
	if _, err := strconv.ParseInt(*v, 10, 64); err == nil {
		return
	}
	if !strings.HasPrefix(*v, "h:") {
		t.Errorf("value %q was stored as itself", *v)
	}
}

func TestARowIsReducedToItsKey(t *testing.T) {
	in := envelope(evidence.Change{
		Operation: evidence.OpUpdate, Schema: "public", Table: "users",
		Key: map[string]*string{"id": ptr("42")},
		Old: map[string]*string{"id": ptr("42"), "email": ptr("old@example.com")},
		New: map[string]*string{"id": ptr("42"), "email": ptr("new@example.com"), "ssn": ptr("078-05-1120")},
	})
	out := newMinimizer(t, "src").Envelope(in).Changes[0]

	if out.Old != nil {
		t.Error("the prior row survived")
	}
	if want := map[string]*string{"id": ptr("42")}; !reflect.DeepEqual(out.Key, want) {
		t.Errorf("key = %v, want id=42", out.Key)
	}
	if want := map[string]*string{"id": ptr("42")}; !reflect.DeepEqual(out.New, want) {
		t.Errorf("new = %v, want id=42 only", out.New)
	}
}

func TestAKeyThatIsNotAnIntegerIsHashedAndStillComparesEqual(t *testing.T) {
	m := newMinimizer(t, "src")
	deleted := m.Envelope(envelope(evidence.Change{
		Operation: evidence.OpDelete, Schema: "public", Table: "users",
		Key: map[string]*string{"email": ptr("a@example.com")},
	})).Changes[0]
	inserted := m.Envelope(envelope(evidence.Change{
		Operation: evidence.OpInsert, Schema: "public", Table: "users",
		Key: map[string]*string{"email": ptr("a@example.com")},
		New: map[string]*string{"email": ptr("a@example.com"), "name": ptr("Ada")},
	})).Changes[0]

	if deleted.Key["email"] == nil {
		t.Fatal("the key column vanished")
	}
	if strings.Contains(*deleted.Key["email"], "example.com") {
		t.Error("an email address was stored as itself")
	}
	if !reflect.DeepEqual(deleted.Key, inserted.Key) {
		t.Error("the same row must hash to the same identity, or a refill is never recognised")
	}
	if !reflect.DeepEqual(deleted.Key, inserted.New) {
		t.Error("the resulting row must reduce to the same key")
	}
}

func TestSQLNullStaysNull(t *testing.T) {
	out := newMinimizer(t, "src").Envelope(envelope(evidence.Change{
		Operation: evidence.OpDelete, Schema: "public", Table: "t",
		Key: map[string]*string{"a": ptr("x"), "b": nil},
	})).Changes[0]

	v, present := out.Key["b"]
	if !present {
		t.Fatal("a NULL key column must stay present: absent and NULL are different states")
	}
	if v != nil {
		t.Error("NULL became a value")
	}
}

// Under REPLICA IDENTITY FULL the key is the row. An integer in it is a
// salary as readily as it is an id.
func TestAWholeRowKeyKeepsNoIntegers(t *testing.T) {
	out := newMinimizer(t, "src").Envelope(envelope(evidence.Change{
		Operation: evidence.OpDelete, Schema: "public", Table: "payroll", KeyIsWholeRow: true,
		Key: map[string]*string{"employee": ptr("7"), "salary": ptr("185000")},
	})).Changes[0]

	for col, v := range out.Key {
		if v == nil {
			t.Fatalf("column %q became NULL", col)
		}
		if !strings.HasPrefix(*v, "h:") {
			t.Errorf("column %q kept its value under a whole-row key", col)
		}
	}
}

func TestAnInsertWithNoKeyKeepsNoValues(t *testing.T) {
	out := newMinimizer(t, "src").Envelope(envelope(evidence.Change{
		Operation: evidence.OpInsert, Schema: "public", Table: "audit",
		New: map[string]*string{"amount": ptr("9000"), "note": ptr("wire to acct 123")},
	})).Changes[0]

	if len(out.New) != 2 {
		t.Fatalf("resulting row has %d columns, want 2: the contract requires a resulting row for an INSERT", len(out.New))
	}
	for col, v := range out.New {
		if v == nil {
			t.Fatalf("column %q became NULL", col)
		}
		if !strings.HasPrefix(*v, "h:") {
			t.Errorf("column %q kept its value", col)
		}
	}
}

func TestTheInputIsNotModified(t *testing.T) {
	in := envelope(evidence.Change{
		Operation: evidence.OpDelete, Schema: "public", Table: "users",
		Key: map[string]*string{"email": ptr("a@example.com")},
		Old: map[string]*string{"email": ptr("a@example.com")},
	})
	before := asJSON(t, in)
	_ = newMinimizer(t, "src").Envelope(in)
	if after := asJSON(t, in); after != before {
		t.Errorf("the input changed:\nbefore %s\nafter  %s", before, after)
	}
}

func TestHashesDoNotJoinAcrossSources(t *testing.T) {
	c := evidence.Change{
		Operation: evidence.OpDelete, Schema: "public", Table: "users",
		Key: map[string]*string{"email": ptr("a@example.com")},
	}
	a := newMinimizer(t, "source-a").Envelope(envelope(c)).Changes[0].Key["email"]
	b := newMinimizer(t, "source-b").Envelope(envelope(c)).Changes[0].Key["email"]
	if *a == *b {
		t.Error("the same value hashed identically under two sources")
	}
}

func TestAShortSecretIsRefused(t *testing.T) {
	if _, err := minimize.New([]byte("too short"), "src"); err == nil {
		t.Fatal("a short secret was accepted")
	}
}

func envelope(changes ...evidence.Change) evidence.Envelope {
	for i := range changes {
		changes[i].Seq = i
	}
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion,
		SourceID:      "src",
		SourceType:    evidence.SourcePostgreSQL,
		Lineage:       "1",
		Begin:         evidence.Position{Raw: "0/1", Ordinal: 1},
		Commit:        evidence.Position{Raw: "0/2", Ordinal: 2},
		CommitTime:    evidence.NewTimestamp(time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC)),
		Changes:       changes,
	}
}

func mergeSizes(before, after map[string]int) map[string]int {
	out := make(map[string]int, len(before))
	for rel, n := range before {
		out[rel] = n
	}
	for rel, n := range after {
		out[rel] = n
	}
	return out
}

func asJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
