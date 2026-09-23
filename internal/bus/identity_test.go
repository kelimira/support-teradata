package bus_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// TestOneConsumerReadsTheWholeCorpus is the test whose absence hid the worst
// defect this package has had.
//
// The round-trip tests build a FRESH Reassembler for each transaction, so they
// never once exercised one consumer reading one bus -- which is the only way it
// is ever used. Keying reassembly on the transaction id alone, this reported:
//
//	in:  1561 transactions, 35953 rows
//	out:  300 transactions,  2810 rows   errors: 0   Pending(): 0
//
// 92% of the evidence destroyed, no error raised, and the counter that exists
// to make loss visible reading zero.
func TestOneConsumerReadsTheWholeCorpus(t *testing.T) {
	envs := corpusEnvelopes(t)
	inRows := 0
	for _, e := range envs {
		inRows += len(e.Changes)
	}

	r := bus.NewReassembler()
	out, outRows := 0, 0
	for _, env := range envs {
		for _, ev := range bus.Encode(env) {
			got, err := r.Add(ev)
			if err != nil {
				t.Fatalf("%s: %v", env.SourceID, err)
			}
			if got != nil {
				out++
				outRows += len(got.Changes)
			}
		}
	}

	if out != len(envs) || outRows != inRows {
		t.Fatalf("one consumer over the corpus: %d/%d transactions and %d/%d rows survived",
			out, len(envs), outRows, inRows)
	}
	if r.Pending() != 0 || r.Abandoned() != 0 {
		t.Fatalf("Pending()=%d Abandoned()=%d after a complete corpus, want 0 and 0",
			r.Pending(), r.Abandoned())
	}
	t.Logf("one Reassembler, %d transactions, %d rows, none lost", out, outRows)
}

// TestTransactionIdsCollideAcrossStreams pins the reason for the composite key.
//
// evidence.Envelope says TransactionRef "is evidence, not identity: PostgreSQL
// xids are 32-bit and wrap". Two streams on one bus will reuse an id, and so
// will one stream whose slot was re-created -- which is what lineage is for.
func TestTransactionIdsCollideAcrossStreams(t *testing.T) {
	mk := func(source, lineage, table string, rows int) []bus.Event {
		env := evidence.Envelope{
			SchemaVersion: "1", SourceID: source, SourceType: evidence.SourcePostgreSQL,
			Lineage: lineage, TransactionRef: "900",
			Begin:  evidence.Position{Raw: "0/1000", Ordinal: 4096},
			Commit: evidence.Position{Raw: "0/2000", Ordinal: 8192},
			// Distinct commit times, so a mixed envelope is detectable by hand.
			CommitTime: mustTimestamp(t, "2026-08-21T00:00:00.000000Z"),
		}
		for i := 0; i < rows; i++ {
			id := table
			env.Changes = append(env.Changes, evidence.Change{
				Seq: i, Operation: evidence.OpDelete, Schema: "public", Table: table,
				Key: map[string]*string{"id": &id},
			})
		}
		return bus.Encode(env)
	}

	for _, tc := range []struct{ name, sourceB, lineageB string }{
		{"different sources", "srcB", "1"},
		{"same source, re-created slot", "srcA", "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := mk("srcA", "1", "tblA", 2)
			b := mk(tc.sourceB, tc.lineageB, "tblB", 2)

			// Interleaved, which is what a shared bus does.
			r := bus.NewReassembler()
			var got []*evidence.Envelope
			for _, ev := range []bus.Event{a[0], b[0], a[1], b[1]} {
				env, err := r.Add(ev)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if env != nil {
					got = append(got, env)
				}
			}

			if len(got) != 2 {
				t.Fatalf("two transactions sharing id %q produced %d envelopes, want 2",
					"900", len(got))
			}
			for _, env := range got {
				for _, c := range env.Changes {
					if c.Table != got[0].Changes[0].Table && env == got[0] {
						t.Fatal("an envelope carries rows from the other transaction")
					}
				}
			}
		})
	}
}

// --- what the platform can and cannot be told ------------------------------

// TestActorUsernameIsNeverNullOnTheWire guards compatibility with the
// platform's model, which declares username as a plain string and REJECTS
// null. Before this split, 0 of 35953 real events parsed.
//
// Asserted on the JSON rather than the struct, because the struct being a
// string is exactly the thing that could be reverted.
func TestActorUsernameIsNeverNullOnTheWire(t *testing.T) {
	checked := 0
	for _, env := range corpusEnvelopes(t) {
		for _, ev := range bus.Encode(env) {
			b, err := json.Marshal(ev)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var raw map[string]any
			if err := json.Unmarshal(b, &raw); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			actor, ok := raw["actor"].(map[string]any)
			if !ok {
				t.Fatal("the platform's actor block is missing")
			}
			if _, isString := actor["username"].(string); !isString {
				t.Fatalf("actor.username is %v, which the platform's model rejects", actor["username"])
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no events checked")
	}
	t.Logf("%d events carry a string username", checked)
}

// TestPlatformActorIsNotAttribution is the other half, and it is the more
// dangerous direction: loss is recoverable, fabrication is not.
//
// The platform's connector fills its actor with the replication connection's
// own configured username. evidence.Actor says a field must never hold "the
// account the monitor itself connects with", so an envelope built from a
// platform event must claim to have observed nothing.
func TestPlatformActorIsNotAttribution(t *testing.T) {
	for _, username := range []string{"unknown", "replicator", "postgres"} {
		t.Run(username, func(t *testing.T) {
			ev := bus.Encode(sample(t))[0]
			ev.TxLast = true
			ev.Actor.Username = username
			ev.QuellActor = nil // a platform producer sets no Quell block

			r := bus.NewReassembler()
			env, err := r.Add(ev)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if env == nil {
				t.Fatal("nothing came back")
			}
			if env.Actor.Known() {
				t.Fatalf("attribution was fabricated from the platform's actor: username=%v",
					*env.Actor.Username)
			}
		})
	}
}

func TestObservedAttributionSurvives(t *testing.T) {
	who, addr := "alice", "10.0.0.7"
	env := sample(t)
	env.Actor = evidence.Actor{Username: &who, ClientAddr: &addr}

	got := throughTheWire(t, env)
	if got == nil {
		t.Fatal("nothing came back")
	}
	if got.Actor.Username == nil || *got.Actor.Username != who {
		t.Fatalf("observed username did not survive: %v", got.Actor.Username)
	}
	if got.Actor.ClientAddr == nil || *got.Actor.ClientAddr != addr {
		t.Fatalf("observed client address did not survive: %v", got.Actor.ClientAddr)
	}
	if got.Actor.Application != nil {
		t.Fatalf("an unobserved field came back observed: %v", *got.Actor.Application)
	}
}

// TestSyntheticTransactionRefComesBackEmpty. TransactionRef is the engine's own
// xid and attribution joins on it, so a manufactured id must not wear its name.
// This is the path that runs today: 12.4 records that the platform populates
// transaction_id on nothing.
func TestSyntheticTransactionRefComesBackEmpty(t *testing.T) {
	env := sample(t)
	env.TransactionRef = ""

	events := bus.Encode(env)
	if events[0].TransactionID == "" {
		t.Fatal("events must still name a transaction for grouping")
	}
	if !events[0].TransactionRefSynthetic {
		t.Fatal("a manufactured id was not marked as one")
	}

	got := throughTheWire(t, env)
	if got == nil {
		t.Fatal("nothing came back")
	}
	if got.TransactionRef != "" {
		t.Fatalf("TransactionRef came back as %q, an ordinal wearing an xid's name", got.TransactionRef)
	}
}

// --- bounds and lateness ---------------------------------------------------

func TestPartialTransactionsAreBounded(t *testing.T) {
	base := bus.Encode(sample(t))[0]
	base.TxLast = false

	r := bus.NewReassembler()
	const n = 6000
	for i := 0; i < n; i++ {
		ev := base
		// A distinct commit position per transaction, which is what makes them
		// distinct transactions.
		ev.CommitOrdinal = uint64(100000 + i)
		ev.TransactionID = itoa(100000 + i)
		if _, err := r.Add(ev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if r.Pending() > 4096 {
		t.Fatalf("Pending() = %d after %d stranded transactions; unbounded holding is "+
			"issue #107 in a new place", r.Pending(), n)
	}
	if r.Abandoned() == 0 {
		t.Fatal("partials were dropped without being counted, so the loss is invisible")
	}
	if r.Pending()+r.Abandoned() != n {
		t.Fatalf("held %d + abandoned %d != %d seen", r.Pending(), r.Abandoned(), n)
	}
}

func TestLateEventAfterCompletionIsReported(t *testing.T) {
	full := bus.Encode(sample(t))

	r := bus.NewReassembler()
	for _, ev := range full {
		if _, err := r.Add(ev); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	// An index past the one that closed it: the transaction was emitted short.
	late := full[len(full)-1]
	late.TxSeq = len(full) + 3
	late.TxLast = false
	if _, err := r.Add(late); err == nil {
		t.Fatal("a row arriving after its transaction was emitted was swallowed")
	} else if !strings.Contains(err.Error(), "arrived afterwards") {
		t.Fatalf("unhelpful error: %v", err)
	}
}

func TestAFailedAssemblyIsNotSuppressedForever(t *testing.T) {
	full := bus.Encode(sample(t))
	for i := range full {
		full[i].CommitTime = "not a timestamp"
	}

	r := bus.NewReassembler()
	var lastErr error
	for _, ev := range full {
		if _, err := r.Add(ev); err != nil {
			lastErr = err
		}
	}
	if lastErr == nil {
		t.Fatal("an unparseable commit time assembled cleanly")
	}
	if r.Pending() != 1 {
		t.Fatalf("Pending() = %d after a failed assembly, want 1: marking it done would "+
			"suppress every later event for it", r.Pending())
	}
}

// --- disagreement between a transaction's own events -----------------------

func TestEventsThatDisagreeAboutTheirTransactionAreRefused(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(*bus.Event)
		want   string
	}{
		{"transaction id", func(e *bus.Event) { e.TransactionID = "999999" }, "two transaction ids"},
		{"commit time", func(e *bus.Event) { e.CommitTime = "2000-01-01T00:00:00.000000Z" }, "commit times"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			full := bus.Encode(sample(t))
			tc.break_(&full[1])

			r := bus.NewReassembler()
			var err error
			for _, ev := range full {
				if _, e := r.Add(ev); e != nil {
					err = e
				}
			}
			if err == nil {
				t.Fatalf("a transaction whose events disagree about their %s assembled cleanly; "+
					"the header is taken from one event and applied to all of them", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("unhelpful error: %v", err)
			}
		})
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
