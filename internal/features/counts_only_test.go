package features_test

import (
	"reflect"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

func countedEnvelope(ordinal uint64, at string, rels ...evidence.RelationCount) evidence.Envelope {
	ts, err := evidence.NewTimestampFromLayout(at)
	if err != nil {
		panic(err)
	}
	total := 0
	for _, r := range rels {
		total += r.Inserted + r.Updated + r.Deleted + r.Truncated
	}
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL, Lineage: "1",
		TransactionRef: "7", Commit: evidence.Position{Raw: "0/10", Ordinal: ordinal}, CommitTime: ts,
		CountsOnly: &evidence.CountsOnly{Reason: evidence.ReasonTooLarge, Changes: total, BudgetBytes: 1, Relations: rels},
	}
}

func keyed(ordinal uint64, at string, op evidence.Operation, table string, ids ...string) evidence.Envelope {
	ts, _ := evidence.NewTimestampFromLayout(at)
	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL, Lineage: "1",
		TransactionRef: "8", Commit: evidence.Position{Raw: "0/20", Ordinal: ordinal}, CommitTime: ts,
	}
	for i, id := range ids {
		v := id
		c := evidence.Change{Seq: i, Operation: op, Schema: "public", Table: table, Key: map[string]*string{"id": &v}}
		if op != evidence.OpDelete {
			c.New = c.Key
		}
		e.Changes = append(e.Changes, c)
	}
	return e
}

// Counts go where counts go, and every feature that needs an identity
// withholds its claim, in the direction that cannot hide destruction.
func TestACountedTransactionContributesCountsAndClaimsNothingElse(t *testing.T) {
	const (
		t1 = "2026-09-24T12:00:00.000000Z"
		t2 = "2026-09-24T12:05:00.000000Z"
	)
	envs := []evidence.Envelope{
		countedEnvelope(0x10, t1,
			evidence.RelationCount{Schema: "public", Table: "orders", Deleted: 950, Updated: 30},
			evidence.RelationCount{Schema: "public", Table: "scratch", Truncated: 1, Inserted: 5}),
		// A later reload of three of the orders, and of the truncated table.
		keyed(0x20, t2, evidence.OpInsert, "orders", "1", "2", "3"),
		keyed(0x21, t2, evidence.OpInsert, "scratch", "1"),
	}
	s := features.Compute(envs, map[string]int{"public.orders": 1000, "public.scratch": 10})

	if s.Deletes != 950 || s.Updates != 30 || s.Inserts != 9 || s.Truncates != 1 || s.MaxDestructive != 951 {
		t.Errorf("totals: deletes %d updates %d inserts %d truncates %d max %d", s.Deletes, s.Updates, s.Inserts, s.Truncates, s.MaxDestructive)
	}
	if s.Proportion != 1 || !s.ProportionKnown {
		t.Errorf("proportion %.3f known %v; a truncate of a sized table is all of it", s.Proportion, s.ProportionKnown)
	}
	if want := []string{"public.orders", "public.scratch"}; !reflect.DeepEqual(s.CountsOnlyRelations, want) {
		t.Errorf("counts-only relations %v, want %v", s.CountsOnlyRelations, want)
	}
	if want := []string{"public.orders", "public.scratch"}; !reflect.DeepEqual(s.UnrefilledRelations, want) {
		t.Errorf("unrefilled %v, want %v: a reload cannot be shown to replace rows nobody could name", s.UnrefilledRelations, want)
	}
	if s.RefillRatio != 0 || s.RefillAfterTruncate {
		t.Errorf("refill ratio %.2f, after truncate %v", s.RefillRatio, s.RefillAfterTruncate)
	}
	for _, d := range s.Destroyed {
		if d.Refilled || d.KeyShapeKnown || d.RowsChurned != 0 {
			t.Errorf("%s claims refill %v, key shape %v, churn %d", d.Relation, d.Refilled, d.KeyShapeKnown, d.RowsChurned)
		}
	}
	if len(s.Overwritten) != 1 || s.Overwritten[0].RowsUnidentified != 30 || s.Overwritten[0].RowsRewritten != 0 || s.Overwritten[0].CountExact {
		t.Errorf("rewrites counted but not identified should be a floor: %+v", s.Overwritten)
	}
	if len(s.Copied) != 2 {
		t.Errorf("copies: %+v", s.Copied)
	}
}

// THE NEGATIVE: without a counted transaction, nothing new appears.
func TestWithoutACountedTransactionNothingIsWithheld(t *testing.T) {
	s := features.Compute([]evidence.Envelope{keyed(0x20, "2026-09-24T12:05:00.000000Z", evidence.OpDelete, "orders", "1", "2")}, nil)
	if s.CountsOnlyRelations != nil {
		t.Errorf("counts-only relations %v in a window with none", s.CountsOnlyRelations)
	}
}
