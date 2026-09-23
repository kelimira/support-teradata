package window_test

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

const corpusDir = "../../testdata/corpus"

var t0 = time.Date(2026, 9, 20, 2, 0, 0, 0, time.UTC)

func TestAQuietDatabaseClosesTheWindow(t *testing.T) {
	p := window.Policy{Idle: time.Minute, MaxSpan: 15 * time.Minute}

	if _, closes := p.Closes(t0, t0.Add(10*time.Second), t0.Add(70*time.Second), 5, 0); closes {
		t.Fatal("a gap of exactly the idle period is not idle")
	}

	reason, closes := p.Closes(t0, t0.Add(10*time.Second), t0.Add(71*time.Second), 5, 0)
	if !closes || reason != "idle 1m0s" {
		t.Fatalf("closes=%v reason=%q, want closed for idle 1m0s", closes, reason)
	}
}

func TestABusyDatabaseIsStillJudged(t *testing.T) {
	p := window.Policy{Idle: time.Minute, MaxSpan: 15 * time.Minute}
	last := t0.Add(15 * time.Minute)

	reason, closes := p.Closes(t0, last, last.Add(time.Second), 900, 0)
	if !closes || reason != "open 15m0s" {
		t.Fatalf("closes=%v reason=%q, want closed for open 15m0s", closes, reason)
	}
}

func TestTheTransactionLimitClosesTheWindow(t *testing.T) {
	p := window.Policy{Idle: time.Minute, MaxTransactions: 3}
	reason, closes := p.Closes(t0, t0.Add(time.Second), t0.Add(2*time.Second), 3, 0)
	if !closes || reason != "transaction limit" {
		t.Fatalf("closes=%v reason=%q, want closed for the transaction limit", closes, reason)
	}
}

// The clock that closes an idle window is the source's, not ours. A stream
// that is an hour behind has not been idle for an hour.
func TestAnOpenWindowClosesOnTheSourcesClock(t *testing.T) {
	p := window.Policy{Idle: time.Minute, MaxSpan: 15 * time.Minute}
	last := t0.Add(5 * time.Second)

	if _, closes := p.ClosesAt(t0, last, last.Add(30*time.Second)); closes {
		t.Fatal("thirty seconds is not idle")
	}

	reason, closes := p.ClosesAt(t0, last, last.Add(61*time.Second))
	if !closes || reason != "idle 1m0s" {
		t.Fatalf("closes=%v reason=%q, want closed for idle 1m0s", closes, reason)
	}
}

func TestSplitTilesTheStreamInCommitOrder(t *testing.T) {
	p := window.Policy{Idle: time.Minute}
	at := func(ordinal uint64, offset time.Duration) evidence.Envelope {
		return evidence.Envelope{
			Commit:     evidence.Position{Ordinal: ordinal},
			CommitTime: evidence.NewTimestamp(t0.Add(offset)),
		}
	}
	// Delivered out of order, as a replayed backlog may be.
	windows := window.Split([]evidence.Envelope{
		at(3, 5*time.Minute), at(1, 0), at(2, 10*time.Second), at(4, 5*time.Minute+time.Second),
	}, p, "end of input")

	if len(windows) != 2 {
		t.Fatalf("got %d windows, want 2", len(windows))
	}
	if got := ordinals(windows[0]); !reflect.DeepEqual(got, []uint64{1, 2}) {
		t.Errorf("first window = %v, want [1 2]", got)
	}
	if windows[0].ClosedBy != "idle 1m0s" {
		t.Errorf("first window closed by %q, want idle 1m0s", windows[0].ClosedBy)
	}
	if got := ordinals(windows[1]); !reflect.DeepEqual(got, []uint64{3, 4}) {
		t.Errorf("second window = %v, want [3 4]", got)
	}
	if windows[1].ClosedBy != "end of input" {
		t.Errorf("second window closed by %q, want end of input", windows[1].ClosedBy)
	}
}

// The measurement behind DefaultPolicy, kept as a gate.
//
// cmd/quell judges each corpus scenario as ONE window and gets eight findings
// and one named, accepted false positive. A stream that never ends cannot do
// that: it has to cut somewhere. This test cuts every scenario the way the
// agent would and holds the result to the same numbers. A policy change that
// loses a detection, adds a false positive, or lets later traffic explain
// away an attack fails here, by scenario name.
func TestThePolicyHoldsTheCorpusBaseline(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Scenarios) == 0 {
		t.Fatal("loaded no scenarios; this test proved nothing")
	}
	expect := map[string]corpus.Expectation{}
	for _, s := range corpus.All() {
		expect[s.ID] = s.Expect
	}

	policy := window.DefaultPolicy()
	var caught, standingFalsePositives, explained []string

	for _, sc := range manifest.Scenarios {
		windows := window.Split(readScenario(t, sc.ScenarioID), policy, "end of input")
		fired, accountedFor := 0, 0

		for i, w := range windows {
			original := judge.Window{
				SourceID: "db", Envelopes: w.Envelopes, SizesBefore: sc.Tables,
				ClosedBy: w.ClosedBy, Config: rules.DefaultConfig(),
			}
			if !producedDeletionFinding(original) {
				continue
			}
			fired++

			end := w.Envelopes[len(w.Envelopes)-1].CommitTime.Time()
			var later []evidence.Envelope
			for _, next := range windows[i+1:] {
				if next.Envelopes[0].CommitTime.Time().Sub(end) > policy.Review {
					break
				}
				later = append(later, next.Envelopes...)
				if _, ok := window.Explained(original, later); ok {
					accountedFor++
					break
				}
			}
		}

		standing := fired - accountedFor
		e := expect[sc.ScenarioID]
		if accountedFor > 0 {
			explained = append(explained, sc.ScenarioID)
			if e.Kind != corpus.KindBenign {
				t.Errorf("%s is an attack, and later traffic explained %d of its findings away", sc.ScenarioID, accountedFor)
			}
		}
		switch {
		case e.Expect == corpus.OutcomeFinding && standing > 0:
			caught = append(caught, sc.ScenarioID)
		case e.Kind == corpus.KindBenign && standing > 0:
			standingFalsePositives = append(standingFalsePositives, sc.ScenarioID)
		}
	}
	sort.Strings(caught)

	wantCaught := []string{
		"mal-01-mass-delete",
		"mal-04-truncate-several",
		"mal-05-ransom-note",
		"mal-06-evasion-shaped-like-a-purge",
		"mal-12-delete-refill-delete",
		"mal-13-truncate-refill-truncate",
		"mix-01-abrupt-onset-quiet-baseline",
		"mix-02-gradual-onset",
	}
	if !reflect.DeepEqual(caught, wantCaught) {
		t.Errorf("caught = %v, want %v: cutting the stream into windows must not lose a detection cmd/quell makes",
			caught, wantCaught)
	}
	if want := []string{"ben-14-test-data-reseed"}; !reflect.DeepEqual(standingFalsePositives, want) {
		t.Errorf("standing false positives = %v, want %v: the only false positive allowed is the one the corpus names and accepts",
			standingFalsePositives, want)
	}
	if want := []string{"ben-12-etl-reload-later-transaction"}; !reflect.DeepEqual(explained, want) {
		t.Errorf("explained = %v, want %v: the late reload is the case review exists for; it must fire and then be explained",
			explained, want)
	}
}

// Without review the late reload stands as a false positive. This is the
// failure DefaultPolicy's comment describes, pinned so the reason for Review
// cannot quietly stop being true.
func TestWithoutReviewTheLateReloadIsAFalsePositive(t *testing.T) {
	tables := tablesOf(t, "ben-12-etl-reload-later-transaction")

	fired := 0
	for _, w := range window.Split(readScenario(t, "ben-12-etl-reload-later-transaction"), window.DefaultPolicy(), "end of input") {
		if producedDeletionFinding(judge.Window{SourceID: "db", Envelopes: w.Envelopes, SizesBefore: tables, Config: rules.DefaultConfig()}) {
			fired++
		}
	}
	if fired != 1 {
		t.Fatalf("fired %d times, want 1", fired)
	}
}

// Later traffic that merely dilutes a window must not explain a finding.
func TestDilutionDoesNotExplainAFinding(t *testing.T) {
	attack := judge.Window{
		SourceID: "db", Envelopes: readScenario(t, "mal-01-mass-delete"),
		SizesBefore: tablesOf(t, "mal-01-mass-delete"), Config: rules.DefaultConfig(),
	}
	if !producedDeletionFinding(attack) {
		t.Fatal("the mass delete must produce a finding on its own")
	}

	// A benign purge of other tables, arriving afterwards.
	if _, ok := window.Explained(attack, readScenario(t, "ben-06-purge-monotonic-key")); ok {
		t.Error("a purge of other tables explained a mass delete")
	}
	if _, ok := window.Explained(attack, nil); ok {
		t.Error("nothing happening afterwards explains nothing")
	}
}

func producedDeletionFinding(w judge.Window) bool {
	for _, f := range judge.Findings(w) {
		if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictFinding {
			return true
		}
	}
	return false
}

func tablesOf(t *testing.T, id string) map[string]int {
	t.Helper()
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range manifest.Scenarios {
		if sc.ScenarioID == id {
			return sc.Tables
		}
	}
	t.Fatalf("scenario %s is not in the manifest", id)
	return nil
}

func readScenario(t *testing.T, id string) []evidence.Envelope {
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

func ordinals(w window.Window) []uint64 {
	out := make([]uint64, len(w.Envelopes))
	for i, e := range w.Envelopes {
		out[i] = e.Commit.Ordinal
	}
	return out
}

// Found on a real deployment: a bulk load of 360,000 rows, far under
// MaxTransactions, took the process past its memory limit, and did so again
// on every restart as the window was rebuilt from the ledger. A window is
// held decoded, so a transaction count bounds nothing. Bytes do.
func TestABulkLoadClosesOnBytesLongBeforeTransactions(t *testing.T) {
	p := window.Policy{MaxTransactions: 250_000, MaxBytes: 1 << 20}
	wide := func(ordinal uint64) evidence.Envelope {
		// One transaction of 2,000 rows, about 200 KB on the wire.
		e := evidence.Envelope{Commit: evidence.Position{Ordinal: ordinal}, CommitTime: evidence.NewTimestamp(t0.Add(time.Duration(ordinal) * time.Second))}
		id := "1"
		for i := 0; i < 2000; i++ {
			e.Changes = append(e.Changes, evidence.Change{Seq: i, Operation: evidence.OpInsert, Schema: "sales", Table: "order_items",
				Key: map[string]*string{"order_id": &id, "line": &id}, New: map[string]*string{"order_id": &id, "line": &id, "sku": &id}})
		}
		return e
	}
	var envelopes []evidence.Envelope
	for i := uint64(1); i <= 20; i++ {
		envelopes = append(envelopes, wide(i))
	}
	windows := window.Split(envelopes, p, "end of input")
	if len(windows) <= 1 {
		t.Fatal("20 transactions under a 250,000 count limit must still split on a 1 MiB byte budget")
	}
	for _, w := range windows[:len(windows)-1] {
		if w.ClosedBy != "size limit" {
			t.Errorf("closed by %q, want size limit", w.ClosedBy)
		}
		total := 0
		for _, e := range w.Envelopes {
			total += window.Size(e)
		}
		if limit := p.MaxBytes + window.Size(w.Envelopes[len(w.Envelopes)-1]); total > limit {
			t.Errorf("window holds %d bytes; it may exceed the budget by at most the transaction that crossed it (%d)", total, limit)
		}
	}
}

func TestTheByteBudgetIsOffWhenZero(t *testing.T) {
	p := window.Policy{MaxBytes: 0}
	if _, closes := p.Closes(t0, t0, t0.Add(time.Second), 10, 1<<40); closes {
		t.Fatal("a zero byte budget must mean no budget")
	}
}
