package pgoutput_test

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

// BenchmarkTransactionMemory measures what one in-progress transaction costs.
//
// A benchmark rather than a test, because the number is a property of the
// workload and asserting one would either be wrong on somebody else's rows or
// so loose it says nothing. Run it when the question comes up:
//
//	go test ./internal/pgoutput -bench TransactionMemory -benchtime 1x
//
// It exists because docs/design/evidence.md called DefaultMaxLineBytes -- 64 MiB
// -- "a memory bound", and that constant bounds the NDJSON READER, which the
// live path reaches zero times (#107). Measured here, one transaction of
// 730,000 changes costs 500 MB to a gigabyte depending on row width, and
// nothing caps it.
func BenchmarkTransactionMemory(b *testing.B) {
	for _, w := range []struct {
		name string
		pad  int
	}{
		{"narrow_id_only", 0},
		{"typical_120B_row", 120},
		{"wide_600B_row", 600},
	} {
		b.Run(w.name, func(b *testing.B) {
			const changes = 200_000
			// DISTINCT per row, and that is the whole measurement.
			//
			// One shared string made all three widths report 704.9 bytes/change
			// to the decimal: 200,000 changes pointed at the same backing array,
			// so the padding cost nothing and the benchmark measured the map and
			// slice overhead three times. Real rows hold different values.
			pad := make([]byte, w.pad)
			for i := range pad {
				pad[i] = 'x'
			}
			prefix := string(pad)

			for n := 0; n < b.N; n++ {
				runtime.GC()
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)

				s := pgoutput.NewStream("s", "1")
				s.Apply(pgoutput.Relation{
					OID: 1, Namespace: "public", Name: "orders",
					ReplicaIdentity: 'f',
					Columns:         []pgoutput.Column{{Key: true, Name: "id"}, {Key: true, Name: "body"}},
				})
				s.Apply(pgoutput.Begin{XID: 7})
				for i := 0; i < changes; i++ {
					s.Apply(pgoutput.Delete{RelationOID: 1, Old: benchRow(prefix, i)})
				}

				runtime.GC()
				runtime.ReadMemStats(&after)
				held := after.HeapAlloc - before.HeapAlloc
				b.ReportMetric(float64(held)/float64(changes), "bytes/change")
				b.ReportMetric(float64(held)/(1<<20), "MiB_held")

				// Committed after measuring, so the cost measured is the cost of
				// holding the transaction open -- which is the unbounded part.
				s.Apply(pgoutput.Commit{CommitLSN: 32, EndLSN: 32,
					CommitTime: time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)})
			}
		})
	}
}

// benchRow builds one row of the synthetic transaction.
//
// EXTRACTED SO A TEST CAN DRIVE THE REAL ONE. The property below -- that each
// row holds its own value rather than pointing at a shared one -- is what the
// whole measurement rests on, and a test that rebuilt the row itself would be
// checking its own copy of the rule. That mistake let a mutation survive
// elsewhere in this repository, in a cap that a seed helper reimplemented.
func benchRow(prefix string, i int) pgoutput.Tuple {
	return pgoutput.Tuple{
		Kind: pgoutput.TupleOld,
		Values: []pgoutput.ColumnValue{
			{Text: fmt.Sprintf("%d", i)},
			{Text: fmt.Sprintf("%s%d", prefix, i)},
		},
	}
}

// THE BUG THIS BENCHMARK ONCE HAD, as a test rather than a comment.
//
// The padding was a single shared string, so 200,000 rows pointed at one
// backing array, the padding cost nothing, and all three widths reported
// 704.9 bytes/change to the decimal. The numbers in
// docs/design/evidence.md §6.1 -- 502, 580 and 937 MiB for a 730,000-change
// transaction -- rest on that being fixed, and nothing checked it.
//
// Asserted on the CAUSE rather than on resident memory, deliberately. A memory
// assertion in a unit test is a flaky assertion; distinctness is exact, and it
// is the property the fix actually established.
func TestBenchmarkRowsDoNotShareOneValue(t *testing.T) {
	pad := make([]byte, 600)
	for i := range pad {
		pad[i] = 'x'
	}
	prefix := string(pad)

	first, second := benchRow(prefix, 0), benchRow(prefix, 1)
	a, b := first.Values[1].Text, second.Values[1].Text
	if a == b {
		t.Fatalf("every row holds the same %d-byte value, so the padding costs nothing "+
			"beyond the first row and the benchmark measures map and slice overhead three "+
			"times over. The memory figures in docs/design/evidence.md depend on this.", len(a))
	}
	if len(a) <= len(pad) || len(b) <= len(pad) {
		t.Errorf("a padded row is %d and %d bytes against %d bytes of padding; the width "+
			"is not reaching the value", len(a), len(b), len(pad))
	}
}
