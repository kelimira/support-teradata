package rules

import (
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
)

// Updates that were counted cannot be counted by row, and the overwrite
// finding says so beside whatever it concluded.
func TestCountedUpdatesAreNamedAsAFloor(t *testing.T) {
	f := features.Set{
		Overwritten:         []features.RelationOverwrite{{Relation: "public.orders", RowsUnidentified: 40_000}},
		CountsOnlyRelations: []string{"public.orders"},
	}
	out := EvaluateOverwrite(f, Config{RewriteLimits: map[string]int{"public.orders": 100}})
	var got *Check
	for i := range out.Checks {
		if out.Checks[i].Name == checkRowIdentity {
			got = &out.Checks[i]
		}
	}
	if got == nil || got.Applied || !strings.HasPrefix(got.Reason, evidence.ReasonTooLarge) {
		t.Fatalf("no not-applied row-identity check: %+v", out.Checks)
	}
	if out.Verdict != VerdictUndecidable {
		t.Errorf("a floor of zero under a ceiling of 100 is %s; uncountable is not small", out.Verdict)
	}

	// THE NEGATIVE: the same rewrite held is not told it was counted.
	f.CountsOnlyRelations = nil
	for _, c := range EvaluateOverwrite(f, Config{RewriteLimits: map[string]int{"public.orders": 100}}).Checks {
		if c.Name == checkRowIdentity {
			t.Errorf("an ordinary rewrite carries %+v", c)
		}
	}
}

// Nothing counted, nothing observed.
func TestNoCountedTransactionNoObservation(t *testing.T) {
	if _, ok := EvaluateOversized([]evidence.Envelope{{}}); ok {
		t.Error("an observation from a window with no counted transaction")
	}
}

// Several counted transactions in one window are one observation -- the
// server keeps one finding per detector per window -- sized for the largest.
func TestSeveralCountedTransactionsAreOneObservation(t *testing.T) {
	tx := func(ordinal uint64, held int64) evidence.Envelope {
		return evidence.Envelope{
			Commit: evidence.Position{Raw: "0/1", Ordinal: ordinal}, TransactionRef: "1",
			CountsOnly: &evidence.CountsOnly{Changes: 1, HeldBytes: held, BudgetBytes: sizing.TaskBudget(512),
				MemoryLimitBytes: 512 << 20, Relations: []evidence.RelationCount{{Schema: "s", Table: "t", Deleted: 1}}},
		}
	}
	out, ok := EvaluateOversized([]evidence.Envelope{tx(1, 200<<20), tx(2, 900<<20)})
	if !ok || len(out.Oversized.Transactions) != 2 {
		t.Fatalf("got %+v", out.Oversized)
	}
	if want := sizing.Recommend(900 << 20); out.Oversized.RecommendedTaskMemoryMiB != want {
		t.Errorf("recommended %d, want %d for the larger", out.Oversized.RecommendedTaskMemoryMiB, want)
	}
	if !strings.Contains(out.Explanation, "2 transactions changed 2 rows") {
		t.Errorf("explanation: %s", out.Explanation)
	}

	if got := out.Oversized.RowsByRelation; len(got) != 1 || got["s.t"] != 2 {
		t.Errorf("rows by relation %v, want s.t: 2", got)
	}

	// Past the largest Fargate task it still names a size, and says no
	// Fargate task can have it.
	out, _ = EvaluateOversized([]evidence.Envelope{tx(1, 64<<30)})
	if out.Oversized.RecommendedTaskMemoryMiB <= sizing.MaxTaskMiB || !strings.Contains(out.Explanation, "more than the 16384 MiB") {
		t.Errorf("a 64 GiB transaction recommended %d: %s", out.Oversized.RecommendedTaskMemoryMiB, out.Explanation)
	}
}
