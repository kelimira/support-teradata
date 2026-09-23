package replay_test

import (
	"bytes"
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/replay"
	"github.com/elastio/database-monitoring-agent/internal/source/fixture"
)

func ptr(s string) *string { return &s }

func envelopeAt(ordinal uint64, lineage string) evidence.Envelope {
	ts, err := evidence.NewTimestampFromLayout("2026-08-19T14:32:07.412000Z")
	if err != nil {
		panic(err)
	}
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion,
		SourceID:      "prod-postgres-01",
		SourceType:    evidence.SourcePostgreSQL,
		Lineage:       lineage,
		Begin:         evidence.Position{Raw: "0/0", Ordinal: ordinal - 1},
		Commit:        evidence.Position{Raw: "0/1", Ordinal: ordinal},
		CommitTime:    ts,
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": ptr("1")},
		}},
	}
}

func runOver(t *testing.T, envelopes []evidence.Envelope) replay.Result {
	t.Helper()
	src := fixture.New("corpus", envelopes)
	defer src.Close()
	result, err := replay.Run(context.Background(), src, ledger.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	return result
}

// The headline property. Everything else in this package exists to serve it.
func TestReplayingTwiceIsByteIdentical(t *testing.T) {
	envelopes := []evidence.Envelope{
		envelopeAt(0x100, "1"), envelopeAt(0x200, "1"), envelopeAt(0x300, "1"),
	}

	first, err := replay.Marshal(runOver(t, envelopes))
	if err != nil {
		t.Fatal(err)
	}

	// A wall clock leaking into the result would show up here, given a gap
	// between the runs.
	time.Sleep(10 * time.Millisecond)

	second, err := replay.Marshal(runOver(t, envelopes))
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(first, second) {
		t.Errorf("two runs over identical input differed\n--- first ---\n%s\n--- second ---\n%s", first, second)
	}
}

// Arrival order is an accident of the filesystem. Commit order is the contract.
func TestArrivalOrderDoesNotChangeTheResult(t *testing.T) {
	ordered := []evidence.Envelope{
		envelopeAt(0x100, "1"), envelopeAt(0x200, "1"), envelopeAt(0x300, "1"),
	}
	shuffled := []evidence.Envelope{
		envelopeAt(0x300, "1"), envelopeAt(0x100, "1"), envelopeAt(0x200, "1"),
	}

	a, err := replay.Marshal(runOver(t, ordered))
	if err != nil {
		t.Fatal(err)
	}
	b, err := replay.Marshal(runOver(t, shuffled))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Errorf("arrival order changed the result\n--- ordered ---\n%s\n--- shuffled ---\n%s", a, b)
	}
}

// Lineages are sorted, so map iteration order cannot leak into the artifact.
func TestMultipleLineagesAreReportedInAStableOrder(t *testing.T) {
	envelopes := []evidence.Envelope{
		envelopeAt(0x100, "3"), envelopeAt(0x100, "1"), envelopeAt(0x100, "2"),
	}

	// Run repeatedly: a map-order leak is intermittent by nature, so one
	// comparison could pass by luck.
	want, err := replay.Marshal(runOver(t, envelopes))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		got, err := replay.Marshal(runOver(t, envelopes))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(want, got) {
			t.Fatalf("run %d differed; lineage order is not stable\n%s", i, got)
		}
	}

	result := runOver(t, envelopes)
	if len(result.Lineages) != 3 {
		t.Fatalf("expected 3 lineages, got %d", len(result.Lineages))
	}
	for i, want := range []string{"1", "2", "3"} {
		if result.Lineages[i].Lineage != want {
			t.Errorf("lineage %d is %q, expected %q", i, result.Lineages[i].Lineage, want)
		}
	}
}

func TestRedeliveryIsCountedAndStoredOnce(t *testing.T) {
	e := envelopeAt(0x100, "1")
	result := runOver(t, []evidence.Envelope{e, e, e})

	if result.Envelopes != 3 {
		t.Errorf("read %d envelopes, expected 3", result.Envelopes)
	}
	if result.Accepted != 1 {
		t.Errorf("accepted %d, expected 1", result.Accepted)
	}
	if result.Duplicates != 2 {
		t.Errorf("counted %d duplicates, expected 2", result.Duplicates)
	}
	if n := len(result.Lineages[0].LogicalIDs); n != 1 {
		t.Errorf("stored %d records, expected 1", n)
	}
}

// A corpus with one malformed fixture should say which one and keep going.
// Aborting turns a one-line fix into a bisect.
func TestRejectionIsReportedAndDoesNotAbortTheRun(t *testing.T) {
	bad := envelopeAt(0x200, "1")
	bad.Changes[0].Key = nil // a deletion that cannot name its row

	result := runOver(t, []evidence.Envelope{
		envelopeAt(0x100, "1"), bad, envelopeAt(0x300, "1"),
	})

	if result.Envelopes != 3 {
		t.Errorf("read %d envelopes, expected all 3", result.Envelopes)
	}
	if result.Accepted != 2 {
		t.Errorf("accepted %d, expected the 2 valid envelopes", result.Accepted)
	}
	if len(result.Rejected) != 1 {
		t.Fatalf("reported %d rejections, expected 1", len(result.Rejected))
	}
	r := result.Rejected[0]
	if r.Index != 1 {
		t.Errorf("rejection reported at index %d, expected 1", r.Index)
	}
	if !strings.Contains(r.Reason, "key") {
		t.Errorf("rejection reason should name the field, got %q", r.Reason)
	}
}

// A lineage whose every envelope was rejected must still appear, and must not
// report an accepted position — that would be an acknowledgement of nothing.
func TestFullyRejectedLineageIsVisibleAndAcknowledgesNothing(t *testing.T) {
	bad := envelopeAt(0x100, "1")
	bad.Changes[0].Key = nil

	result := runOver(t, []evidence.Envelope{bad})

	if len(result.Lineages) != 1 {
		t.Fatalf("expected the lineage to be visible, got %d", len(result.Lineages))
	}
	l := result.Lineages[0]
	if l.Accepted != 0 || len(l.LogicalIDs) != 0 {
		t.Errorf("lineage reports %d accepted", l.Accepted)
	}
	if l.HighestAccepted.Ordinal != 0 {
		t.Errorf("a lineage that accepted nothing reports position %x", l.HighestAccepted.Ordinal)
	}
}

// The determinism rule, asserted directly rather than inferred from two runs
// happening to agree: no clock value may appear anywhere in the artifact.
func TestResultCarriesNoWallClock(t *testing.T) {
	var timeType = reflect.TypeOf(time.Time{})

	var walk func(reflect.Type, string)
	walk = func(typ reflect.Type, path string) {
		if typ == timeType || typ.ConvertibleTo(timeType) && typ.Kind() == reflect.Struct {
			t.Errorf("%s is a clock value; a result must be reproducible by re-running", path)
			return
		}
		switch typ.Kind() {
		case reflect.Struct:
			for i := 0; i < typ.NumField(); i++ {
				f := typ.Field(i)
				walk(f.Type, path+"."+f.Name)
			}
		case reflect.Slice, reflect.Array, reflect.Ptr:
			walk(typ.Elem(), path+"[]")
		case reflect.Map:
			walk(typ.Elem(), path+"[k]")
		}
	}
	walk(reflect.TypeOf(replay.Result{}), "Result")
}

// A run over nothing is not a clean run.
func TestEmptySourceIsVisibleInTheResult(t *testing.T) {
	result := runOver(t, nil)
	if result.Envelopes != 0 || result.Accepted != 0 {
		t.Errorf("unexpected counts: %+v", result)
	}
	if len(result.Lineages) != 0 {
		t.Errorf("an empty source produced %d lineages", len(result.Lineages))
	}
}

// The corpus on disk must replay, or every result computed from it is suspect.
func TestGoldenFixturesReplay(t *testing.T) {
	src, err := fixture.OpenFile("golden", "../../testdata/envelopes/duplicate_delivery.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	result, err := replay.Run(context.Background(), src, ledger.NewMemory())
	if err != nil {
		t.Fatal(err)
	}
	if result.Envelopes != 2 {
		t.Fatalf("read %d envelopes from the redelivery fixture, expected 2", result.Envelopes)
	}
	if result.Accepted != 1 || result.Duplicates != 1 {
		t.Errorf("expected 1 accepted and 1 duplicate, got %d and %d", result.Accepted, result.Duplicates)
	}
}

// divergentLedger reports an accepted position that disagrees with what its
// read path returns.
//
// It exists because two views of a correct ledger always agree, so no test
// against a correct one can prove which view replay actually consulted. That
// distinction is the acknowledgement invariant: the ledger is the sole
// authority on what a source may acknowledge, and deriving the position from
// the last record read back would quietly relocate that authority.
type divergentLedger struct {
	ledger.Ledger
	claim evidence.Position
}

func (d divergentLedger) Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error) {
	return d.claim, true, nil
}

func TestAcknowledgeablePositionComesFromTheLedger(t *testing.T) {
	claim := evidence.Position{Raw: "0/DEAD", Ordinal: 0xDEAD}
	led := divergentLedger{Ledger: ledger.NewMemory(), claim: claim}

	src := fixture.New("corpus", []evidence.Envelope{
		envelopeAt(0x100, "1"), envelopeAt(0x200, "1"),
	})
	defer src.Close()

	result, err := replay.Run(context.Background(), src, led)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Lineages) != 1 {
		t.Fatalf("expected one lineage, got %d", len(result.Lineages))
	}
	if got := result.Lineages[0].HighestAccepted; got != claim {
		t.Errorf("reported %+v; the acknowledgeable position must come from the ledger, not from the last record read back", got)
	}
}

// The determinism claim used to hold only while nothing was rejected. Validation
// errors were joined in map-iteration order, and replay embeds that message
// verbatim, so the artifact varied run to run exactly when something had gone
// wrong — the case where a reproducible record matters most.
func TestResultIsDeterministicWhenEvidenceIsRejected(t *testing.T) {
	bad := envelopeAt(0x200, "1")
	bad.Changes[0].Key = nil
	bad.Changes[0].Table = ""
	bad.Changes[0].Schema = ""
	blank := ""
	bad.Actor = evidence.Actor{Username: &blank, ClientAddr: &blank, Application: &blank}

	envelopes := []evidence.Envelope{envelopeAt(0x100, "1"), bad, envelopeAt(0x300, "1")}

	first, err := replay.Marshal(runOver(t, envelopes))
	if err != nil {
		t.Fatal(err)
	}
	// Map iteration order varies per run within a process too, so repeat.
	for i := 0; i < 50; i++ {
		again, err := replay.Marshal(runOver(t, envelopes))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(first, again) {
			t.Fatalf("run %d produced different bytes with a rejection present\n--- first ---\n%s\n--- run %d ---\n%s",
				i, first, i, again)
		}
	}

	result := runOver(t, envelopes)
	if len(result.Rejected) != 1 {
		t.Fatalf("expected 1 rejection, got %d", len(result.Rejected))
	}
	if !strings.Contains(result.Rejected[0].Reason, ";") {
		t.Error("the rejection should report several problems at once; this test is only meaningful if it does")
	}
}
