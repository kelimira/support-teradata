package ledger_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

type described interface {
	ledger.Ledger
	Meta(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]ledger.Meta, error)
	Range(ctx context.Context, sourceID, lineage string, after, through evidence.Position) ([]evidence.Envelope, error)
}

// Meta says of each record what decoding it would, without decoding it, and
// Range decodes exactly the records between two positions. Both ledgers, and
// the file ledger across a reopen and a prune, which rebuild and rewrite the
// index Meta reads.
func TestMetaDescribesWhatRangeDecodes(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "ledger")
	all := []evidence.Envelope{envelope(t, "rs", 10, 5), envelope(t, "rs", 20, 50), envelope(t, "rs", 30, 1), envelope(t, "rs", 40, 7)}

	check := func(name string, l described, from int) {
		t.Helper()
		want := all[from:]
		metas, err := l.Meta(ctx, "rs", "1", evidence.Position{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(metas) != len(want) {
			t.Fatalf("%s: %d described, want %d", name, len(metas), len(want))
		}
		for i, e := range want {
			m := metas[i]
			if m.Ordinal != e.Commit.Ordinal || !m.CommitTime.Equal(e.CommitTime.Time()) || m.Size != window.Size(e) {
				t.Errorf("%s: record %d described as %+v; it is at %d, %v, %d bytes", name, i, m, e.Commit.Ordinal, e.CommitTime.Time(), window.Size(e))
			}
		}
		if got, _ := l.Meta(ctx, "rs", "1", evidence.Position{Ordinal: 10}, 2); len(got) != 2 || got[0].Ordinal != 20 {
			t.Errorf("%s: Meta after 10, limit 2: %+v", name, got)
		}
		got, err := l.Range(ctx, "rs", "1", evidence.Position{Ordinal: 10}, evidence.Position{Ordinal: 30})
		if err != nil {
			t.Fatal(err)
		}
		if w := []uint64{20, 30}; !sameOrdinals(ordinalsOf(got), w) {
			t.Errorf("%s: Range (10, 30] = %v, want %v", name, ordinalsOf(got), w)
		}
		if got, _ := l.Range(ctx, "rs", "1", evidence.Position{Ordinal: 40}, evidence.Position{Ordinal: 90}); len(got) != 0 {
			t.Errorf("%s: an empty range decoded %d", name, len(got))
		}
	}

	mem := ledger.NewMemory()
	for _, e := range all {
		if _, err := mem.Accept(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	check("memory", mem, 0)

	f := openLedger(t, path)
	acceptAll(t, f, all...)
	check("file", f, 0)
	f.Close()

	f = openLedger(t, path)
	check("file reopened", f, 0)
	if _, err := f.Prune(ctx, "rs", "1", evidence.Position{Ordinal: 20}); err != nil {
		t.Fatal(err)
	}
	check("file pruned", f, 1)
}
