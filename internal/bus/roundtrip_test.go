package bus_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// corpusEnvelopes reads every recorded transaction in the corpus.
//
// The whole corpus rather than a handful of hand-written cases: the question
// this file exists to answer is whether the platform's event format can carry
// Quell's evidence at all, and a format that survives examples chosen by the
// person who wrote the encoder has not been tested against anything.
func corpusEnvelopes(t *testing.T) []evidence.Envelope {
	t.Helper()

	root, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("no go.mod above the test directory")
		}
		root = parent
	}

	paths, err := filepath.Glob(filepath.Join(root, "testdata", "corpus", "*.ndjson"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(paths) == 0 {
		// A silent zero here would make every assertion below vacuous.
		t.Fatal("no corpus files found; this test would otherwise pass by checking nothing")
	}

	var all []evidence.Envelope
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open %s: %v", p, err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		all = append(all, envs...)
	}
	return all
}

// throughTheWire encodes, serialises, deserialises and reassembles -- the
// actual path, including JSON, because a test that hands Go structs straight to
// the reassembler would not notice a field that fails to marshal.
func throughTheWire(t *testing.T, env evidence.Envelope) *evidence.Envelope {
	t.Helper()

	r := bus.NewReassembler()
	var out *evidence.Envelope
	for _, ev := range bus.Encode(env) {
		b, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("marshal event: %v", err)
		}
		var got bus.Event
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatalf("unmarshal event: %v", err)
		}
		env, err := r.Add(got)
		if err != nil {
			t.Fatalf("reassemble: %v", err)
		}
		if env != nil {
			out = env
		}
	}
	return out
}

func TestCorpusSurvivesTheWire(t *testing.T) {
	envs := corpusEnvelopes(t)

	changes := 0
	for _, want := range envs {
		got := throughTheWire(t, want)
		if got == nil {
			t.Fatalf("%s: nothing came back", want.SourceID)
		}
		changes += len(want.Changes)

		wantJSON, err := evidence.Marshal(want)
		if err != nil {
			t.Fatalf("marshal want: %v", err)
		}
		gotJSON, err := evidence.Marshal(*got)
		if err != nil {
			t.Fatalf("marshal got: %v", err)
		}
		if string(wantJSON) != string(gotJSON) {
			t.Fatalf("%s did not survive the wire:\n want %s\n  got %s",
				want.SourceID, wantJSON, gotJSON)
		}

		// Byte equality is necessary and not sufficient: an envelope that
		// round-trips but no longer validates would still be useless.
		if err := got.Validate(); err != nil {
			t.Fatalf("%s: reassembled envelope does not validate: %v", want.SourceID, err)
		}
	}

	t.Logf("%d transactions, %d row changes survived encode -> JSON -> reassemble",
		len(envs), changes)
}

// TestThreeStateSurvives is the reason this format was believed workable at
// all: an absent column and a column holding SQL NULL must stay different.
//
// The corpus is searched for a real instance rather than a case being invented,
// so the test fails if the corpus stops containing one -- at which point the
// guarantee is untested and somebody should know.
func TestThreeStateSurvives(t *testing.T) {
	envs := corpusEnvelopes(t)

	nulls, absents := 0, 0
	for _, env := range envs {
		got := throughTheWire(t, env)
		if got == nil {
			t.Fatalf("%s: nothing came back", env.SourceID)
		}
		for i, c := range env.Changes {
			for _, col := range []struct {
				name string
				m    map[string]*string
				back map[string]*string
			}{
				{"old", c.Old, got.Changes[i].Old},
				{"new", c.New, got.Changes[i].New},
				{"key", c.Key, got.Changes[i].Key},
			} {
				for name, v := range col.m {
					back, present := col.back[name]
					if !present {
						t.Fatalf("%s: %s column %q vanished", env.SourceID, col.name, name)
					}
					if (v == nil) != (back == nil) {
						t.Fatalf("%s: %s column %q changed null-ness: %v -> %v",
							env.SourceID, col.name, name, v, back)
					}
					if v == nil {
						nulls++
					}
				}
				for name := range col.back {
					if _, present := col.m[name]; !present {
						t.Fatalf("%s: %s column %q appeared from nowhere", env.SourceID, col.name, name)
					}
					absents++
				}
			}
		}
	}

	// The corpus now carries SQL NULL, and this test is evidence again.
	//
	// It did not: 67,276 columns and not one null, every null in the files being
	// an actor field (#118). A mutation collapsing nil into absent passed the
	// entire 1,561-transaction round-trip and was caught only by the constructed
	// case below. Since the corpus grew null-bearing changes the same mutation
	// fails HERE too, which is what closing that gap was for.
	if nulls == 0 {
		t.Errorf("%d columns examined and not one SQL NULL. The corpus lost its "+
			"null-bearing changes, and this test is back to asserting nothing "+
			"about the distinction it exists to protect (#118)", absents)
	}
	t.Logf("%d columns examined; %d NULL-valued", absents, nulls)
}

// TestNullAndAbsentStayDistinct is the guarantee the wire format exists to keep.
//
// Constructed rather than recorded, because the corpus has no SQL NULL anywhere
// in a column (#118). The distinction is the stated reason a binary decoder
// beats a text one, so testing it against inputs that cannot contain it would
// be the emptiest kind of green.
func TestNullAndAbsentStayDistinct(t *testing.T) {
	val := "present"
	env := evidence.Envelope{
		SchemaVersion:  "1",
		SourceID:       "three-state",
		SourceType:     evidence.SourcePostgreSQL,
		Lineage:        "1",
		TransactionRef: "42",
		Commit:         evidence.Position{Raw: "0/1000", Ordinal: 4096},
		CommitTime:     mustTimestamp(t, "2026-08-21T00:00:00.000000Z"),
		Changes: []evidence.Change{{
			Seq:       0,
			Operation: evidence.OpUpdate,
			Schema:    "public",
			Table:     "t",
			Key:       map[string]*string{"id": &val},
			// "gone" is absent, "null_col" is present and NULL, "val" has a
			// value. All three must still be distinguishable at the far end.
			Old: map[string]*string{"id": &val, "null_col": nil, "val": &val},
			New: map[string]*string{"id": &val, "null_col": nil},
		}},
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("the constructed envelope is not valid, so the test would prove nothing: %v", err)
	}

	got := throughTheWire(t, env)
	if got == nil {
		t.Fatal("nothing came back")
	}
	c := got.Changes[0]

	if v, present := c.Old["null_col"]; !present {
		t.Fatal("a NULL column became absent: the two states collapsed")
	} else if v != nil {
		t.Fatalf("a NULL column arrived holding %q", *v)
	}
	if _, present := c.New["val"]; present {
		t.Fatal("an absent column appeared holding a value: the two states collapsed")
	}
	if v, present := c.Old["val"]; !present || v == nil || *v != "present" {
		t.Fatalf("a valued column did not survive: present=%v v=%v", present, v)
	}
}

func mustTimestamp(t *testing.T, s string) evidence.Timestamp {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout(s)
	if err != nil {
		t.Fatalf("timestamp %q: %v", s, err)
	}
	return ts
}

// --- what the reassembler must refuse -------------------------------------

func sample(t *testing.T) evidence.Envelope {
	t.Helper()
	for _, env := range corpusEnvelopes(t) {
		if len(env.Changes) >= 4 {
			return env
		}
	}
	t.Fatal("no corpus transaction with four or more changes")
	return evidence.Envelope{}
}

func feed(t *testing.T, events []bus.Event) (*evidence.Envelope, *bus.Reassembler) {
	t.Helper()
	r := bus.NewReassembler()
	var out *evidence.Envelope
	for _, ev := range events {
		env, err := r.Add(ev)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if env != nil {
			out = env
		}
	}
	return out, r
}

func TestRefusesTransactionsThatDidNotArriveWhole(t *testing.T) {
	full := bus.Encode(sample(t))

	cases := []struct {
		name   string
		events []bus.Event
		why    string
	}{
		{"front removed", full[1:], "MAXLEN trims the oldest entries"},
		{"middle removed", append(append([]bus.Event{}, full[:1]...), full[2:]...), "a stranded batch is a contiguous run from wherever the consumer died"},
		{"tail removed", full[:len(full)-1], "the final event carries the mark that closes it"},
		{"only the last", full[len(full)-1:], "a commit alone is not a transaction"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, r := feed(t, tc.events)
			if got != nil {
				t.Fatalf("emitted a transaction that was missing rows (%s); "+
					"every share computed from it would measure what survived", tc.why)
			}
			if r.Pending() != 1 {
				t.Fatalf("Pending() = %d, want 1: the loss must be visible, not held quietly", r.Pending())
			}
		})
	}
}

func TestRedeliveryDoesNotDuplicate(t *testing.T) {
	full := bus.Encode(sample(t))

	// Every event twice, which is what an at-least-once bus is allowed to do.
	var doubled []bus.Event
	for _, ev := range full {
		doubled = append(doubled, ev, ev)
	}

	r := bus.NewReassembler()
	emitted := 0
	for _, ev := range doubled {
		env, err := r.Add(ev)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if env != nil {
			emitted++
		}
	}
	if emitted != 1 {
		t.Fatalf("emitted %d transactions from one delivered twice, want 1", emitted)
	}
	if r.Pending() != 0 {
		t.Fatalf("Pending() = %d after a complete transaction, want 0", r.Pending())
	}
}

func TestInterleavedTransactionsBothArrive(t *testing.T) {
	envs := corpusEnvelopes(t)
	var a, b evidence.Envelope
	for _, env := range envs {
		if len(env.Changes) >= 2 {
			if a.SourceID == "" {
				a = env
				continue
			}
			if env.TransactionRef != a.TransactionRef || env.SourceID != a.SourceID {
				b = env
				break
			}
		}
	}
	if a.SourceID == "" || b.SourceID == "" {
		t.Skip("corpus has no two distinct multi-change transactions")
	}

	ea, eb := bus.Encode(a), bus.Encode(b)
	if ea[0].TransactionID == eb[0].TransactionID {
		t.Skip("the two chosen transactions share an id")
	}

	// Strictly alternating, so neither is contiguous on the wire.
	var mixed []bus.Event
	for i := 0; i < len(ea) || i < len(eb); i++ {
		if i < len(ea) {
			mixed = append(mixed, ea[i])
		}
		if i < len(eb) {
			mixed = append(mixed, eb[i])
		}
	}

	r := bus.NewReassembler()
	var ids []string
	for _, ev := range mixed {
		env, err := r.Add(ev)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if env != nil {
			ids = append(ids, env.TransactionRef)
		}
	}
	if len(ids) != 2 {
		t.Fatalf("reassembled %d transactions from two interleaved, want 2 (%v)", len(ids), ids)
	}
	if r.Pending() != 0 {
		t.Fatalf("Pending() = %d, want 0", r.Pending())
	}
}

func TestEventWithNoTransactionIsRefused(t *testing.T) {
	ev := bus.Encode(sample(t))[0]
	ev.TransactionID = ""

	r := bus.NewReassembler()
	if _, err := r.Add(ev); err == nil {
		t.Fatal("accepted an event naming no transaction")
	} else if !strings.Contains(err.Error(), "names no transaction") {
		t.Fatalf("unhelpful error: %v", err)
	}
}

// A whole-row identity must survive the bus, or a consumer reads a keyless
// relation as composite-keyed (#106) -- and a MySQL producer has exactly the
// same distinction to make, which is the whole reason the flag is on the wire
// rather than inferred at either end.
func TestWholeRowIdentitySurvivesTheWire(t *testing.T) {
	kind, payload := "k1", "p1"
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: "full", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "42",
		Begin:      evidence.Position{Raw: "0/1000", Ordinal: 4096},
		Commit:     evidence.Position{Raw: "0/2000", Ordinal: 8192},
		CommitTime: mustTimestamp(t, "2026-08-21T00:00:00.000000Z"),
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "vfy", Table: "full_id",
			KeyIsWholeRow: true,
			Key:           map[string]*string{"kind": &kind, "payload": &payload},
			Old:           map[string]*string{"kind": &kind, "payload": &payload},
		}},
	}
	if err := env.Validate(); err != nil {
		t.Fatalf("the constructed envelope is not valid: %v", err)
	}

	got := throughTheWire(t, env)
	if got == nil {
		t.Fatal("nothing came back")
	}
	if !got.Changes[0].KeyIsWholeRow {
		t.Error("the whole-row identity was lost crossing the bus; the far end now " +
			"reads a keyless relation as composite-keyed")
	}
}
