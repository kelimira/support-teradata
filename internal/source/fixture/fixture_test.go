package fixture

import (
	"context"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/evidence"
)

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
		Begin:         evidence.Position{Raw: "0/0", Ordinal: ordinal - 1},
		Commit:        evidence.Position{Raw: "0/1", Ordinal: ordinal},
		CommitTime:    t,
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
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

func TestCancellationStopsReplay(t *testing.T) {
	var envelopes []evidence.Envelope
	for i := uint64(1); i <= 100; i++ {
		envelopes = append(envelopes, envelope(i*0x10, "2026-08-19T14:00:00.000000Z"))
	}

	ctx, cancel := context.WithCancel(context.Background())
	src := New("fixture-01", envelopes)
	out, _ := src.Envelopes(ctx)

	<-out // take one, then walk away
	cancel()

	// Draining must terminate rather than block: the producer selects on the
	// context, so the channel closes.
	for range out {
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
