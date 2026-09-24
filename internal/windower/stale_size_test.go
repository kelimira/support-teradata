package windower_test

import (
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

var staleT0 = time.Date(2026, 9, 24, 12, 0, 0, 0, time.UTC)

// txn is one transaction on public.orders: n changes of op, keys from first.
func txn(ordinal uint64, at time.Time, op evidence.Operation, first, n int) evidence.Envelope {
	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "src", SourceType: evidence.SourcePostgreSQL, Lineage: "src-1",
		TransactionRef: strconv.FormatUint(ordinal, 10),
		Begin:          evidence.Position{Raw: fmt.Sprintf("0/%X", ordinal), Ordinal: ordinal},
		Commit:         evidence.Position{Raw: fmt.Sprintf("0/%X", ordinal), Ordinal: ordinal},
		CommitTime:     evidence.NewTimestamp(at),
	}
	for i := range n {
		v := strconv.Itoa(first + i)
		c := evidence.Change{Seq: i, Operation: op, Schema: "public", Table: "orders", Key: map[string]*string{"id": &v}}
		if op == evidence.OpInsert {
			c.New = c.Key
		}
		e.Changes = append(e.Changes, c)
	}
	return e
}

func gapsIn(t *testing.T, r *rig, window int) []rules.Gap {
	t.Helper()
	if len(r.store.windows) <= window {
		t.Fatalf("only %d windows judged", len(r.store.windows))
	}
	for _, f := range r.store.windows[window].Findings {
		if f.Detector == rules.DetectorBulkDeletion {
			return f.Gaps
		}
	}
	return nil
}

// THE FALSE GAP, reproduced. A DELETE of all 1,000 orders is carried by the
// stream and judged in its own window. PostgreSQL's estimate, reltuples, does
// not move until ANALYZE runs, so the sample before the next window -- 500
// ordinary INSERTs -- still reads 1,000. Autoanalyze runs after the INSERTs
// and the sample after that window reads 500. Within the second window
// nothing was removed, so 1,000 to 500 read as 500 rows that vanished with no
// event: a data-loss signal for rows the stream DID carry, one window earlier.
func TestAStaleSampleAfterALargeDeleteIsNotAGap(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.baseline = map[string]int{"public.orders": 1000}
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")

	r.accept(txn(0x100, staleT0, evidence.OpDelete, 1, 1000))
	r.tick(w) // judged; the estimate is stale and still reads 1,000

	r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpInsert, 5001, 500))
	r.sizes = map[string]int{"public.orders": 500} // autoanalyze ran after the INSERTs
	r.tick(w)

	if gaps := gapsIn(t, r, 1); len(gaps) != 0 {
		t.Errorf("the INSERT window reports rows that vanished off-stream: %+v", gaps)
	}
}

// The same sequence with the estimate's time known, as the agent samples it:
// made before the DELETE, so the DELETE is credited. And a truncate is
// credited as everything the estimate counted.
func TestRemovalsAfterTheEstimateAreCreditedToTheNextWindow(t *testing.T) {
	for _, op := range []evidence.Operation{evidence.OpDelete, evidence.OpTruncate} {
		t.Run(string(op), func(t *testing.T) {
			analysed := map[string]time.Time{"public.orders": staleT0.Add(-time.Hour)}
			r := newRig(t, map[string]int{"public.orders": 1000})
			r.baseline, r.baselineAt, r.sizesAt = map[string]int{"public.orders": 1000}, analysed, analysed
			r.quiet = 2 * time.Minute
			w := r.windower("src", "src-1")

			first := txn(0x100, staleT0, evidence.OpDelete, 1, 1000)
			if op == evidence.OpTruncate {
				first = txn(0x100, staleT0, evidence.OpTruncate, 0, 0)
				first.Changes = []evidence.Change{{Seq: 0, Operation: evidence.OpTruncate, Schema: "public", Table: "orders"}}
			}
			r.accept(first)
			r.tick(w)

			r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpInsert, 5001, 500))
			r.sizes, r.sizesAt = map[string]int{"public.orders": 500}, map[string]time.Time{"public.orders": staleT0.Add(11 * time.Minute)}
			r.tick(w)
			if gaps := gapsIn(t, r, 1); len(gaps) != 0 {
				t.Errorf("rows the stream carried before the window read as a gap: %+v", gaps)
			}
		})
	}
}

// THE REAL GAP STILL FIRES, and only what the stream did not carry is in it.
// 300 orders are deleted through the stream; before the table is analysed,
// the partition holding the other 700 is dropped, which replicates nothing.
// Crediting the 300 must not explain away the 700.
func TestAnInvisibleLossAfterCarriedRemovalsIsStillAGap(t *testing.T) {
	analysed := map[string]time.Time{"public.orders": staleT0.Add(-time.Hour)}
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.baseline, r.baselineAt, r.sizesAt = map[string]int{"public.orders": 1000}, analysed, analysed
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")

	r.accept(txn(0x100, staleT0, evidence.OpDelete, 1, 300))
	r.tick(w)

	// The partition is dropped, and the only thing the stream carries in the
	// next window is one unrelated insert. The table is analysed after.
	r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpInsert, 5001, 1))
	r.sizes, r.sizesAt = map[string]int{"public.orders": 1}, map[string]time.Time{"public.orders": staleT0.Add(11 * time.Minute)}
	r.tick(w)

	gaps := gapsIn(t, r, 1)
	if len(gaps) != 1 || gaps[0].Unexplained != 699 {
		t.Fatalf("the dropped partition reports %+v, want 699 rows unexplained (1000 - 300 carried - 1 left)", gaps)
	}
}

// Each removal is credited once. When the estimate was refreshed after the
// DELETE it already reflects it, and crediting it again would hide that many
// rows of a later invisible loss.
func TestARemovalTheEstimateReflectsIsNotCreditedAgain(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.baseline, r.baselineAt = map[string]int{"public.orders": 1000}, map[string]time.Time{"public.orders": staleT0.Add(-time.Hour)}
	r.sizesAt = r.baselineAt
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")

	r.accept(txn(0x100, staleT0, evidence.OpDelete, 1, 300))
	r.tick(w)

	// Autoanalyze ran after the DELETE: the sample before the next window
	// reads 700 and says so. Then the partition with the 700 goes.
	r.baseline, r.baselineAt = map[string]int{"public.orders": 700}, map[string]time.Time{"public.orders": staleT0.Add(5 * time.Minute)}
	r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpInsert, 5001, 1))
	r.sizes, r.sizesAt = map[string]int{"public.orders": 1}, map[string]time.Time{"public.orders": staleT0.Add(11 * time.Minute)}
	r.tick(w)

	if gaps := gapsIn(t, r, 1); len(gaps) != 1 || gaps[0].Unexplained != 699 {
		t.Fatalf("got %+v, want 699 unexplained: the 300 are already out of the 700", gaps)
	}
}

// The log survives a restart, and it is the log that does the work: the same
// restart without it reports the false gap. That second half is the negative
// control, and it is also the one case the log cannot cover, a relation
// whose removals predate the first start with a log.
func TestTheRemovalLogSurvivesARestart(t *testing.T) {
	for _, kept := range []bool{true, false} {
		r := newRig(t, map[string]int{"public.orders": 1000})
		r.baseline = map[string]int{"public.orders": 1000}
		r.quiet = 2 * time.Minute
		path := filepath.Join(t.TempDir(), "ledger.removals")
		w := r.windower("src", "src-1")
		w.HistoryPath = path

		r.accept(txn(0x100, staleT0, evidence.OpDelete, 1, 1000))
		r.tick(w)

		// A new process, over the same ledger and server.
		w = r.windower("src", "src-1")
		if kept {
			w.HistoryPath = path
		}
		r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpInsert, 5001, 500))
		r.sizes = map[string]int{"public.orders": 500}
		r.tick(w)

		gaps := gapsIn(t, r, 1)
		switch {
		case kept && len(gaps) != 0:
			t.Errorf("with the log kept, the restarted windower reports %+v", gaps)
		case !kept && len(gaps) == 0:
			t.Error("without the log the false gap is gone too, so the log is not what removes it")
		}
	}
}
