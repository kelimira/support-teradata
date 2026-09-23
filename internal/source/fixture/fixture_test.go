package fixture

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

func strptr(s string) *string { return &s }

// lsn renders an ordinal the way PostgreSQL does, so a fixture's raw position
// and its ordinal agree.
func lsn(ordinal uint64) string {
	return fmt.Sprintf("%X/%X", ordinal>>32, ordinal&0xFFFFFFFF)
}

func envelope(ordinal uint64, commit string) evidence.Envelope {
	t, err := evidence.NewTimestampFromLayout(commit)
	if err != nil {
		panic(err)
	}
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion,
		SourceID:      "fixture-01",
		SourceType:    evidence.SourcePostgreSQL,
		Lineage:       "1",
		Begin:         evidence.Position{Raw: lsn(ordinal - 1), Ordinal: ordinal - 1},
		Commit:        evidence.Position{Raw: lsn(ordinal), Ordinal: ordinal},
		CommitTime:    t,
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": strptr("1")},
		}},
	}
}

func TestReplaysInRecordedOrder(t *testing.T) {
	want := []uint64{0x100, 0x200, 0x300}
	var envelopes []evidence.Envelope
	for _, o := range want {
		envelopes = append(envelopes, envelope(o, "2026-08-19T14:00:00.000000Z"))
	}

	src := New("fixture-01", envelopes)
	if src.Len() != len(want) {
		t.Fatalf("staged %d envelopes, expected %d", src.Len(), len(want))
	}

	out, errs := src.Envelopes(context.Background())
	var got []uint64
	for e := range out {
		got = append(got, e.Commit.Ordinal)
	}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}

	if len(got) != len(want) {
		t.Fatalf("replayed %d envelopes, expected %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("position %d: replayed %x, recorded %x", i, got[i], want[i])
		}
	}
}

func TestOpenReadsNDJSON(t *testing.T) {
	line, err := evidence.Marshal(envelope(0x100, "2026-08-19T14:00:00.000000Z"))
	if err != nil {
		t.Fatal(err)
	}
	src, err := Open("fixture-01", strings.NewReader(string(line)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if src.Len() != 1 {
		t.Fatalf("expected 1 envelope, got %d", src.Len())
	}
	if src.ID() != "fixture-01" {
		t.Errorf("id is %q", src.ID())
	}
}

// The previous version of this test drained the channel to completion after
// cancelling, so it passed whether or not cancellation was honoured — deleting
// the entire select left the suite green. This version never drains: if the
// producer ignores the context it stays blocked on a send, the channel is never
// closed, and the deadline fires.
func TestCancellationStopsReplay(t *testing.T) {
	const staged = 100
	var envelopes []evidence.Envelope
	for i := uint64(1); i <= staged; i++ {
		envelopes = append(envelopes, envelope(i*0x10, "2026-08-19T14:00:00.000000Z"))
	}

	ctx, cancel := context.WithCancel(context.Background())
	src := New("fixture-01", envelopes)
	out, _ := src.Envelopes(ctx)

	<-out // take one, then walk away
	cancel()

	received := 1
	deadline := time.After(2 * time.Second)
	for {
		select {
		case _, open := <-out:
			if !open {
				if received >= staged {
					t.Errorf("replay delivered all %d envelopes; cancellation was ignored", staged)
				}
				return
			}
			received++
			if received > staged {
				t.Fatal("received more envelopes than were staged")
			}
		case <-deadline:
			t.Fatal("the stream did not close after cancellation; the producer is blocked on a send")
		}
	}
}

// Close must release a producer whose caller walked away without cancelling —
// the natural shape once a rule has seen enough. Previously Close returned nil
// and released nothing, leaking one goroutine per abandoned stream.
func TestCloseReleasesAnAbandonedProducer(t *testing.T) {
	var envelopes []evidence.Envelope
	for i := uint64(1); i <= 100; i++ {
		envelopes = append(envelopes, envelope(i*0x10, "2026-08-19T14:00:00.000000Z"))
	}

	before := runtime.NumGoroutine()

	for i := 0; i < 5; i++ {
		src := New("fixture-01", envelopes)
		out, _ := src.Envelopes(context.Background())
		<-out // read one and abandon it
		if err := src.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// Give the released producers a moment to unwind.
	for i := 0; i < 100; i++ {
		if runtime.NumGoroutine() <= before+1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leaked := runtime.NumGoroutine() - before; leaked > 1 {
		t.Errorf("%d goroutines leaked across 5 abandoned streams", leaked)
	}
}

func TestCloseIsSafeToCallTwice(t *testing.T) {
	src := New("fixture-01", nil)
	if err := src.Close(); err != nil {
		t.Fatal(err)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("second Close returned %v", err)
	}
}

// A fixture that loads and replays garbage silently changes every result
// computed from it, so validation happens where the fixture can be fixed.
func TestOpenRejectsInvalidEnvelopes(t *testing.T) {
	bad := envelope(0x100, "2026-08-19T14:00:00.000000Z")
	bad.Changes[0].Key = nil // a delete that cannot name its row

	line, err := evidence.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open("fixture-01", strings.NewReader(string(line)+"\n")); err == nil {
		t.Error("an invalid envelope loaded without complaint")
	}
}

// Determinism is meant to be structural: a source whose contents the caller can
// still mutate would replay differently on the second run.
func TestStagedEnvelopesAreNotAliasedToTheCaller(t *testing.T) {
	envelopes := []evidence.Envelope{envelope(0x100, "2026-08-19T14:00:00.000000Z")}
	src := New("fixture-01", envelopes)

	envelopes[0].Commit.Ordinal = 0xDEAD

	got := mustDrain(t, src)
	if len(got) != 1 {
		t.Fatalf("replayed %d envelopes", len(got))
	}
	if got[0].Commit.Ordinal != 0x100 {
		t.Errorf("replay saw %x; the caller mutated staged evidence", got[0].Commit.Ordinal)
	}
}

func TestReadingAllGoldenFixturesSucceeds(t *testing.T) {
	// A fixture the corpus cannot load is a fixture that silently stops
	// contributing to every result computed from it.
	src, err := OpenFile("golden", "../../../testdata/envelopes/multi_table.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	if src.Len() == 0 {
		t.Fatal("loaded no envelopes; this test proved nothing")
	}
	for _, e := range mustDrain(t, src) {
		if err := e.Validate(); err != nil {
			t.Errorf("golden fixture envelope is invalid: %v", err)
		}
	}
}

func mustDrain(t *testing.T, src *Source) []evidence.Envelope {
	t.Helper()
	out, errs := src.Envelopes(context.Background())
	var got []evidence.Envelope
	for e := range out {
		got = append(got, e)
	}
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	return got
}
