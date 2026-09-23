package ledger_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
)

func openLedger(t *testing.T, path string) *ledger.File {
	t.Helper()
	l, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func acceptAll(t *testing.T, l *ledger.File, envelopes ...evidence.Envelope) {
	t.Helper()
	for _, e := range envelopes {
		if _, err := l.Accept(context.Background(), e); err != nil {
			t.Fatalf("accept %s: %v", e.LogicalID(), err)
		}
	}
}

func ordinalsOf(envelopes []evidence.Envelope) []uint64 {
	out := make([]uint64, len(envelopes))
	for i, e := range envelopes {
		out[i] = e.Commit.Ordinal
	}
	return out
}

func sameOrdinals(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// The bound is on bytes known before decoding, so a read never hands out
// more than the budget plus the one record that crossed it.
func TestSinceBytesStopsBeforeTheRecordThatWouldCrossTheBudget(t *testing.T) {
	ctx := context.Background()
	l := openLedger(t, filepath.Join(t.TempDir(), "quell.ndjson"))
	acceptAll(t, l, envelope(t, "rs", 10, 5), envelope(t, "rs", 20, 5), envelope(t, "rs", 30, 5))

	one, err := evidence.Marshal(envelope(t, "rs", 10, 5))
	if err != nil {
		t.Fatal(err)
	}
	// Room for two records and not a third.
	got, err := l.SinceBytes(ctx, "rs", "1", evidence.Position{}, 2*len(one)+len(one)/2)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{10, 20}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("got %v, want %v", ordinalsOf(got), want)
	}

	// Strictly after, like Since.
	got, err = l.SinceBytes(ctx, "rs", "1", evidence.Position{Ordinal: 20}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{30}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("after 20: got %v, want %v", ordinalsOf(got), want)
	}
}

// A single transaction larger than the whole budget is still returned, alone:
// a window that could never be read would never be judged.
func TestSinceBytesAlwaysReturnsAtLeastOneRecord(t *testing.T) {
	ctx := context.Background()
	l := openLedger(t, filepath.Join(t.TempDir(), "quell.ndjson"))
	acceptAll(t, l, envelope(t, "rs", 10, 500), envelope(t, "rs", 20, 500))

	got, err := l.SinceBytes(ctx, "rs", "1", evidence.Position{}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{10}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("got %v, want exactly the first record", ordinalsOf(got))
	}

	// And an unknown stream is empty, not an error.
	got, err = l.SinceBytes(ctx, "nobody", "1", evidence.Position{}, 1)
	if err != nil || len(got) != 0 {
		t.Errorf("unknown stream: got %v, %v", got, err)
	}
}

// A pruned record is gone at once from every read, the file shrinks, and the
// high-water mark stays where it was.
func TestPruneDropsWhatIsBeforeThePositionAndKeepsTheRest(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	l := openLedger(t, path)
	acceptAll(t, l, envelope(t, "rs", 10, 50), envelope(t, "rs", 20, 50), envelope(t, "rs", 30, 50), envelope(t, "rs", 40, 50))
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	n, err := l.Prune(ctx, "rs", "1", evidence.Position{Ordinal: 30})
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if n != 2 {
		t.Errorf("pruned %d records, want 2", n)
	}

	got, err := l.Since(ctx, "rs", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{30, 40}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("after prune Since returns %v, want %v", ordinalsOf(got), want)
	}
	if _, found, _ := l.Get(ctx, envelope(t, "rs", 10, 50).LogicalID()); found {
		t.Error("a pruned record is still retrievable by id")
	}
	if l.Len() != 2 {
		t.Errorf("Len = %d, want 2", l.Len())
	}
	accepted, ok, err := l.Accepted(ctx, "rs", "1")
	if err != nil || !ok || accepted.Ordinal != 40 {
		t.Errorf("accepted = %v %v %v, want 40", accepted, ok, err)
	}

	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Errorf("the file did not shrink: %d bytes before, %d after", before.Size(), after.Size())
	}

	// The ledger keeps working on the compacted file: a further accept lands
	// after the survivors and the lock is still held.
	acceptAll(t, l, envelope(t, "rs", 50, 50))
	if second, err := ledger.OpenFile(path); err == nil {
		second.Close()
		t.Fatal("a second handle was allowed after compaction; the lock did not follow the file")
	}

	// And a restart sees exactly the survivors, not the pruned records.
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openLedger(t, path)
	got, err = reopened.Since(ctx, "rs", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{30, 40, 50}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("after reopen Since returns %v, want %v: a prune that comes undone on restart is not a prune",
			ordinalsOf(got), want)
	}
}

// The newest record survives whatever the position, so Accepted can be
// derived from the file on the next open and a coverage gap has a boundary.
func TestPruneNeverDropsTheNewestRecord(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	l := openLedger(t, path)
	acceptAll(t, l, envelope(t, "rs", 10, 5), envelope(t, "rs", 20, 5))

	if _, err := l.Prune(ctx, "rs", "1", evidence.Position{Ordinal: 1000}); err != nil {
		t.Fatal(err)
	}
	got, err := l.Since(ctx, "rs", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{20}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("got %v, want the newest record alone", ordinalsOf(got))
	}

	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openLedger(t, path)
	accepted, ok, err := reopened.Accepted(ctx, "rs", "1")
	if err != nil || !ok || accepted.Ordinal != 20 {
		t.Errorf("after reopen accepted = %v %v %v, want 20", accepted, ok, err)
	}
}

// Pruning one stream leaves every other stream exactly as it was, and a
// prune with nothing to drop rewrites nothing.
func TestPruneIsScopedToOneStream(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "quell.ndjson")
	l := openLedger(t, path)
	acceptAll(t, l, envelope(t, "a", 10, 5), envelope(t, "a", 20, 5), envelope(t, "b", 10, 5), envelope(t, "b", 20, 5))

	if n, err := l.Prune(ctx, "a", "1", evidence.Position{Ordinal: 20}); err != nil || n != 1 {
		t.Fatalf("prune a: %d %v", n, err)
	}
	got, err := l.Since(ctx, "b", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{10, 20}; !sameOrdinals(ordinalsOf(got), want) {
		t.Errorf("stream b = %v, want untouched %v", ordinalsOf(got), want)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := l.Prune(ctx, "a", "1", evidence.Position{Ordinal: 20}); err != nil || n != 0 {
		t.Fatalf("second prune: %d %v", n, err)
	}
	if n, err := l.Prune(ctx, "nobody", "1", evidence.Position{Ordinal: 20}); err != nil || n != 0 {
		t.Fatalf("prune of an unknown stream: %d %v", n, err)
	}
	again, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !again.ModTime().Equal(info.ModTime()) || again.Size() != info.Size() {
		t.Error("a prune with nothing to drop rewrote the file")
	}
}
