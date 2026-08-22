package pgoutput_test

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/pgoutput"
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
					s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
						Kind: pgoutput.TupleOld,
						Values: []pgoutput.ColumnValue{
							{Text: fmt.Sprintf("%d", i)},
							{Text: fmt.Sprintf("%s%d", prefix, i)},
						},
					}})
				}

				runtime.GC()
				runtime.ReadMemStats(&after)
				held := after.HeapAlloc - before.HeapAlloc
				b.ReportMetric(float64(held)/float64(changes), "bytes/change")
				b.ReportMetric(float64(held)/(1<<20), "MB_held")

				// Committed after measuring, so the cost measured is the cost of
				// holding the transaction open -- which is the unbounded part.
				s.Apply(pgoutput.Commit{CommitLSN: 32, EndLSN: 32,
					CommitTime: time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)})
			}
		})
	}
}
