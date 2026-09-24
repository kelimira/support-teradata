package pgoutput

import (
	"bytes"
	"fmt"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/minimize"
)

var budgetCommit = time.Date(2026, 9, 24, 12, 0, 0, 0, time.UTC)

// ordersAndLog are two relations: orders keyed on an integer, and an audit log
// with no key of its own.
func ordersAndLog() []any {
	return []any{
		Relation{OID: 1, Namespace: "public", Name: "orders", ReplicaIdentity: 'd',
			Columns: []Column{{Key: true, Name: "id"}, {Name: "body"}}},
		Relation{OID: 2, Namespace: "audit", Name: "log", ReplicaIdentity: 'f',
			Columns: []Column{{Key: true, Name: "at"}, {Key: true, Name: "what"}}},
	}
}

// bigTransaction deletes n orders, inserts n/10 log rows, updates n/20
// orders, and truncates the log, in one transaction committing at lsn.
func bigTransaction(xid uint32, lsn uint64, n int) []any {
	msgs := []any{Begin{XID: xid, FinalLSN: lsn}}
	for i := 1; i <= n; i++ {
		msgs = append(msgs, Delete{RelationOID: 1, Old: Tuple{Kind: TupleKey,
			Values: []ColumnValue{{Text: strconv.Itoa(i)}, {Null: true}}}})
	}
	for i := 1; i <= n/10; i++ {
		msgs = append(msgs, Insert{RelationOID: 2, New: Tuple{Kind: TupleNew,
			Values: []ColumnValue{{Text: fmt.Sprintf("2026-09-24 12:%02d", i%60)}, {Text: "removed order " + strconv.Itoa(i)}}}})
	}
	for i := 1; i <= n/20; i++ {
		msgs = append(msgs, Update{RelationOID: 1, New: Tuple{Kind: TupleNew,
			Values: []ColumnValue{{Text: strconv.Itoa(n + i)}, {Text: "kept"}}}})
	}
	msgs = append(msgs, Truncate{RelationOIDs: []uint32{2}})
	return append(msgs, Commit{CommitLSN: lsn, EndLSN: lsn + 8, CommitTime: budgetCommit})
}

func minimiser(t testing.TB) func(evidence.Change) evidence.Change {
	m, err := minimize.New([]byte("0123456789abcdef0123456789abcdef"), "src")
	if err != nil {
		t.Fatal(err)
	}
	return m.Change
}

// run applies msgs to a stream under budget and returns every envelope, and
// the most the stream ever held while a transaction was open.
func run(t testing.TB, budget Budget, msgs []any) ([]evidence.Envelope, int64) {
	t.Helper()
	s := NewStream("src", "1")
	s.SetChangeTransform(minimiser(t))
	s.SetBudget(budget)
	var out []evidence.Envelope
	var peak int64
	for _, m := range msgs {
		env, err := s.Apply(m)
		if err != nil {
			t.Fatal(err)
		}
		if s.held > peak {
			peak = s.held
		}
		if env != nil {
			out = append(out, *env)
		}
	}
	return out, peak
}

func marshal(t testing.TB, e evidence.Envelope) []byte {
	t.Helper()
	b, err := evidence.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A transaction far past the budget is counted, never held past the budget,
// and the counts are exactly what a held transaction would have counted.
func TestATransactionPastTheBudgetIsCountedNotHeld(t *testing.T) {
	const n = 20_000
	msgs := append(ordersAndLog(), bigTransaction(900, 0x5000, n)...)
	budget := Budget{Bytes: 64 << 10, MemoryLimit: 512 << 20}

	envs, peak := run(t, budget, msgs)
	if len(envs) != 1 {
		t.Fatalf("got %d envelopes, want 1", len(envs))
	}
	e := envs[0]
	if peak > budget.Bytes {
		t.Errorf("held %d bytes, past the %d budget", peak, budget.Bytes)
	}
	if e.CountsOnly == nil || len(e.Changes) != 0 {
		t.Fatalf("a %d-change transaction under a %d-byte budget was not counted: %d changes held", n, budget.Bytes, len(e.Changes))
	}
	if err := e.Validate(); err != nil {
		t.Fatalf("a counts-only envelope does not validate: %v", err)
	}

	// The same transaction held whole, with no budget, counted by hand.
	whole, _ := run(t, Budget{}, msgs)
	want := map[string]*evidence.RelationCount{}
	for _, c := range whole[0].Changes {
		rel := c.Schema + "." + c.Table
		if want[rel] == nil {
			want[rel] = &evidence.RelationCount{Schema: c.Schema, Table: c.Table, RelationOID: c.RelationOID}
		}
		switch c.Operation {
		case evidence.OpInsert:
			want[rel].Inserted++
		case evidence.OpUpdate:
			want[rel].Updated++
		case evidence.OpDelete:
			want[rel].Deleted++
		case evidence.OpTruncate:
			want[rel].Truncated++
		}
	}
	co := e.CountsOnly
	if co.Changes != len(whole[0].Changes) {
		t.Errorf("counted %d changes, the transaction carried %d", co.Changes, len(whole[0].Changes))
	}
	if len(co.Relations) != 2 || co.Relations[0].Relation() != "audit.log" || co.Relations[1].Relation() != "public.orders" {
		t.Fatalf("relations are %+v, want audit.log then public.orders", co.Relations)
	}
	for _, r := range co.Relations {
		w := want[r.Relation()]
		if r.Inserted != w.Inserted || r.Updated != w.Updated || r.Deleted != w.Deleted || r.Truncated != w.Truncated || r.RelationOID != w.RelationOID {
			t.Errorf("%s counted %+v, want %+v", r.Relation(), r, *w)
		}
		if r.ValueBytes <= 0 {
			t.Errorf("%s saw no value bytes", r.Relation())
		}
	}
	if co.Reason != evidence.ReasonTooLarge || co.BudgetBytes != budget.Bytes || co.MemoryLimitBytes != budget.MemoryLimit {
		t.Errorf("the record does not say why or under what: %+v", co)
	}
	if co.HeldBytes <= budget.Bytes {
		t.Errorf("held_bytes %d is not the estimate for the whole transaction", co.HeldBytes)
	}
	if e.Commit.Ordinal != 0x5000 || e.TransactionRef != "900" || !e.CommitTime.Time().Equal(budgetCommit) {
		t.Errorf("the counted transaction lost its identity: %+v", e)
	}

	// What is written is small: counts, not a transaction.
	if b := marshal(t, e); len(b) > 2048 {
		t.Errorf("a counts-only record is %d bytes", len(b))
	}
}

// THE NEGATIVE: a transaction under the budget comes out byte for byte as it
// does with no budget at all, and the stream after a counted transaction
// holds the next one whole.
func TestATransactionUnderTheBudgetIsUnchanged(t *testing.T) {
	small := bigTransaction(901, 0x6000, 40)
	big := bigTransaction(902, 0x7000, 20_000)
	msgs := append(append(append(ordersAndLog(), small...), big...), bigTransaction(903, 0x8000, 40)...)

	unbounded, _ := run(t, Budget{}, msgs)
	bounded, _ := run(t, Budget{Bytes: 64 << 10}, msgs)
	if len(bounded) != 3 {
		t.Fatalf("got %d envelopes", len(bounded))
	}
	for _, i := range []int{0, 2} {
		if !bytes.Equal(marshal(t, unbounded[i]), marshal(t, bounded[i])) {
			t.Errorf("transaction %d under the budget changed:\n with: %s\n  w/o: %s", i, marshal(t, bounded[i]), marshal(t, unbounded[i]))
		}
	}
	if bounded[1].CountsOnly == nil {
		t.Error("the large transaction between them was held")
	}
}

// The same stream under the same budget gives the same bytes: a restart that
// redelivers a counted transaction counts it identically.
func TestCountingIsDeterministic(t *testing.T) {
	msgs := append(ordersAndLog(), bigTransaction(904, 0x9000, 5_000)...)
	a, _ := run(t, Budget{Bytes: 32 << 10}, msgs)
	b, _ := run(t, Budget{Bytes: 32 << 10}, msgs)
	if !bytes.Equal(marshal(t, a[0]), marshal(t, b[0])) {
		t.Error("the same transaction under the same budget was counted differently")
	}
}

// Counting still refuses what holding would refuse: a change to a relation
// the stream has no definition for is a gap, not a count.
func TestACountedTransactionStillRefusesAnUnnamedRelation(t *testing.T) {
	s := NewStream("src", "1")
	s.SetBudget(Budget{Bytes: 1})
	for _, m := range append(ordersAndLog(), Begin{XID: 1, FinalLSN: 16},
		Delete{RelationOID: 1, Old: Tuple{Kind: TupleKey, Values: []ColumnValue{{Text: "1"}, {Null: true}}}}) {
		if _, err := s.Apply(m); err != nil {
			t.Fatal(err)
		}
	}
	if !s.Counting() {
		t.Fatal("a one-byte budget did not switch to counting")
	}
	if _, err := s.Apply(Delete{RelationOID: 99, Old: Tuple{Kind: TupleKey, Values: []ColumnValue{{Text: "1"}}}}); err == nil {
		t.Error("a change to an undefined relation was counted")
	}
}

// The estimate decides when to stop holding, so it must not be lower than
// what holding actually costs. Measured against the heap, for the shapes the
// agent holds most: a DELETE by integer key, one by a hashed text key, an
// INSERT and an UPDATE (key and projected row), and a FULL-identity INSERT.
func TestTheEstimateIsNotLowerThanTheHeap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a few hundred megabytes")
	}
	for _, c := range []struct {
		name    string
		ident   byte
		textKey bool
		op      string
	}{
		{"delete, integer key", 'd', false, "D"},
		{"delete, text key", 'd', true, "D"},
		{"insert, integer key", 'd', false, "I"},
		{"update, integer key", 'd', false, "U"},
		{"insert, full identity", 'f', false, "I"},
	} {
		t.Run(c.name, func(t *testing.T) {
			const n = 100_000
			cols := []Column{{Key: true, Name: "id"}}
			for j := 1; j < 4; j++ {
				cols = append(cols, Column{Name: fmt.Sprintf("c%d", j), Key: c.ident == 'f'})
			}
			tuple := func(i int, kind TupleKind) Tuple {
				key := strconv.Itoa(i + 1)
				if c.textKey {
					key = fmt.Sprintf("user%d@example.com", i)
				}
				tp := Tuple{Kind: kind}
				for j := range cols {
					switch {
					case j == 0:
						tp.Values = append(tp.Values, ColumnValue{Text: key})
					case kind == TupleKey && c.ident != 'f':
						tp.Values = append(tp.Values, ColumnValue{Null: true})
					default:
						tp.Values = append(tp.Values, ColumnValue{Text: fmt.Sprintf("value-%d-%d-%020d", i, j, i)})
					}
				}
				return tp
			}
			// Built one at a time inside the measurement, as a live decoder
			// allocates each tuple fresh: a held key can share its bytes
			// with the tuple it came from, and those bytes are then part of
			// what holding costs.
			message := func(i int) any {
				switch c.op {
				case "D":
					return Delete{RelationOID: 1, Old: tuple(i, TupleKey)}
				case "I":
					return Insert{RelationOID: 1, New: tuple(i, TupleNew)}
				}
				return Update{RelationOID: 1, New: tuple(i, TupleNew)}
			}

			s := NewStream("src", "1")
			s.SetChangeTransform(minimiser(t))
			s.SetBudget(Budget{Bytes: 1 << 40})
			if _, err := s.Apply(Relation{OID: 1, Namespace: "public", Name: "t", ReplicaIdentity: c.ident, Columns: cols}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Apply(Begin{XID: 1, FinalLSN: 16}); err != nil {
				t.Fatal(err)
			}
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := range n {
				if _, err := s.Apply(message(i)); err != nil {
					t.Fatal(err)
				}
			}
			runtime.GC()
			runtime.ReadMemStats(&after)
			actual := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			ratio := float64(s.held) / float64(actual)
			t.Logf("held %d B/change, estimated %d B/change, ratio %.2f", actual/n, s.held/n, ratio)
			if ratio < 1 {
				t.Errorf("the estimate is %.2f of the heap: an estimate that runs low is an out-of-memory kill", ratio)
			}
			if ratio > 1.6 {
				t.Errorf("the estimate is %.2f of the heap: that high, the budget counts transactions it could hold", ratio)
			}
			runtime.KeepAlive(s)
		})
	}
}
