package rules

import (
	"fmt"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
)

// DetectorOversizedTransaction is not a detector of destruction but of the
// agent's own limits: a transaction in this window was too large to hold in
// memory, so the window was judged from counts. A Finding for the same reason
// the coverage gap is one: the seam, the identity and the board treat it like
// everything else, and a customer is told in the same place they read
// findings.
const DetectorOversizedTransaction = "quell.oversized_transaction"

// Oversized is what an oversized-transaction observation reports. The first
// five fields are the shape the server and UI read (shared-services#357);
// Transactions is the detail behind them.
type Oversized struct {
	// RowsByRelation is the rows each relation had inserted, updated or
	// deleted by the counted transactions, summed. Truncates are not rows
	// and are not in it; Transactions carries them.
	RowsByRelation map[string]int `json:"rows_by_relation"`

	// BytesSeen is the bytes of column values the stream carried for them.
	BytesSeen int64 `json:"bytes_seen"`

	// MemoryLimitBytes and BudgetBytes are those of the largest transaction:
	// the task's memory limit (zero when none could be found; the budget
	// then came from GOMEMLIMIT, or from the smallest task's), and the
	// in-memory budget it crossed.
	MemoryLimitBytes int64 `json:"memory_limit_bytes"`
	BudgetBytes      int64 `json:"budget_bytes"`

	// RecommendedTaskMemoryMiB is the smallest task memory whose budget would
	// have held the largest of them whole, with headroom: a preset (512,
	// 1024, 2048, 4096) when one is enough, else a larger multiple of 1024,
	// which can be more than a Fargate task can have (sizing.Recommend).
	RecommendedTaskMemoryMiB int `json:"recommended_task_memory_mib"`

	// Transactions is every counted transaction in the window, in commit
	// order. Almost always one; a window can hold several, and the server
	// keeps one finding per detector per window, so they are reported
	// together rather than as findings that would displace one another.
	Transactions []OversizedTransaction `json:"transactions"`
}

// OversizedTransaction is one transaction recorded as counts.
type OversizedTransaction struct {
	TransactionRef string `json:"transaction_ref,omitempty"`
	CommitPosition string `json:"commit_position"`
	CommitTime     string `json:"commit_time"`
	Changes        int    `json:"changes"`
	// BytesSeen is the bytes of column values the stream carried for it.
	BytesSeen int64 `json:"bytes_seen"`
	// HeldBytes is the estimate of what holding it whole would have cost.
	HeldBytes int64               `json:"held_bytes"`
	Relations []OversizedRelation `json:"relations"`
}

// OversizedRelation is what one counted transaction did to one relation.
type OversizedRelation struct {
	Relation  string `json:"relation"`
	Inserted  int    `json:"inserted"`
	Updated   int    `json:"updated"`
	Deleted   int    `json:"deleted"`
	Truncated int    `json:"truncated"`
	BytesSeen int64  `json:"bytes_seen"`
}

// EvaluateOversized reports the transactions a window counted rather than
// held. ok is false when there were none, which is every ordinary window, and
// then nothing is added to what the window reports.
//
// The verdict is undecidable and the severity none: nothing here says data
// was destroyed -- the deletion finding beside it says that, from the counts
// -- only that the window was judged with less than usual, and what it would
// take not to be.
func EvaluateOversized(envelopes []evidence.Envelope) (Finding, bool) {
	o := Oversized{RowsByRelation: map[string]int{}}
	var largest int64 = -1
	relations := map[string]bool{}
	for _, e := range evidence.SortedByCommit(envelopes) {
		co := e.CountsOnly
		if co == nil {
			continue
		}
		p := pointOf(e)
		t := OversizedTransaction{
			TransactionRef: p.TransactionRef, CommitPosition: p.CommitPosition, CommitTime: p.CommitTime,
			Changes: co.Changes, BytesSeen: co.ValueBytes, HeldBytes: co.HeldBytes,
		}
		for _, r := range co.Relations {
			t.Relations = append(t.Relations, OversizedRelation{
				Relation: r.Relation(), Inserted: r.Inserted, Updated: r.Updated,
				Deleted: r.Deleted, Truncated: r.Truncated, BytesSeen: r.ValueBytes,
			})
			relations[r.Relation()] = true
			o.RowsByRelation[r.Relation()] += r.Inserted + r.Updated + r.Deleted
		}
		o.BytesSeen += co.ValueBytes
		o.Transactions = append(o.Transactions, t)
		if co.HeldBytes > largest {
			largest = co.HeldBytes
			o.MemoryLimitBytes, o.BudgetBytes = co.MemoryLimitBytes, co.BudgetBytes
		}
	}
	if len(o.Transactions) == 0 {
		return Finding{}, false
	}
	o.RecommendedTaskMemoryMiB = sizing.Recommend(largest)

	rels := make([]string, 0, len(relations))
	for r := range relations {
		rels = append(rels, r)
	}
	sort.Strings(rels)

	out := Finding{
		RulesetVersion: RulesetVersion, FeatureVersion: FeatureVersion,
		Detector: DetectorOversizedTransaction,
		Verdict:  VerdictUndecidable, Severity: SeverityNone,
		Relations: rels, RelationsTouched: rels,
		Oversized: &o,
	}
	if obs := observe(envelopes, func(e evidence.Envelope) bool { return e.CountsOnly != nil }); obs.Transactions > 0 {
		out.Observed = &obs
	}
	out.Checks = []Check{{
		Name: "transaction-budget", Applied: true,
		Detail: fmt.Sprintf("%s: estimated %s to hold whole, against a budget of %s%s",
			describeOversizedChanges(o.Transactions), mib(largest), mib(o.BudgetBytes), limitNote(o.MemoryLimitBytes)),
	}}
	out.Explanation = fmt.Sprintf("%s, too large for this agent to hold in memory (estimated %s against a budget of %s%s), "+
		"so this window was judged from its row counts: proportions and declared limits applied, "+
		"and the checks that match rows by identity did not. %s",
		describeOversizedChanges(o.Transactions), mib(largest), mib(o.BudgetBytes), limitNote(o.MemoryLimitBytes),
		recommendation(o.RecommendedTaskMemoryMiB))
	return out, true
}

func describeOversizedChanges(ts []OversizedTransaction) string {
	if len(ts) == 1 {
		t := ts[0]
		return fmt.Sprintf("transaction %s changed %d rows (%s)", t.CommitPosition, t.Changes, describeOversizedRelations(t.Relations))
	}
	total := 0
	for _, t := range ts {
		total += t.Changes
	}
	return fmt.Sprintf("%d transactions changed %d rows between them", len(ts), total)
}

func describeOversizedRelations(rs []OversizedRelation) string {
	parts := make([]string, 0, len(rs))
	for _, r := range rs {
		var what []string
		for _, c := range []struct {
			n    int
			verb string
		}{{r.Deleted, "deleted"}, {r.Inserted, "inserted"}, {r.Updated, "updated"}} {
			if c.n > 0 {
				what = append(what, fmt.Sprintf("%d %s", c.n, c.verb))
			}
		}
		if r.Truncated > 0 {
			what = append(what, "truncated")
		}
		parts = append(parts, r.Relation+" "+strings.Join(what, ", "))
	}
	return strings.Join(parts, "; ")
}

func recommendation(mibs int) string {
	if mibs > sizing.MaxTaskMiB {
		return fmt.Sprintf("Holding it whole would take a task with %d MiB of memory, more than the %d MiB a Fargate task can have, "+
			"so transactions this large are judged from their counts at any size", mibs, sizing.MaxTaskMiB)
	}
	return fmt.Sprintf("A task with %d MiB of memory would hold it whole", mibs)
}

func limitNote(limit int64) string {
	if limit <= 0 {
		return ", with no task memory limit found"
	}
	return fmt.Sprintf(" under a %s memory limit", mib(limit))
}

func mib(b int64) string { return fmt.Sprintf("%d MiB", (b+(1<<20)-1)>>20) }

// countsOnlyAmong is the relations in rels that a counts-only transaction
// changed in this window, in rels' order.
func countsOnlyAmong(f features.Set, rels []string) []string {
	if len(f.CountsOnlyRelations) == 0 {
		return nil
	}
	var out []string
	for _, r := range rels {
		if contains(f.CountsOnlyRelations, r) {
			out = append(out, r)
		}
	}
	return out
}

// Check names that only a counts-only window carries.
const (
	checkExplainedLater = "explained-by-later-activity"
	checkRowIdentity    = "row-identity"
)

// tooLargeReason is a check's Reason when a counts-only transaction kept it
// from running: the shared reason first, so every such check can be found by
// it, then what it could not do.
func tooLargeReason(what string, rels []string) string {
	return fmt.Sprintf("%s: %s %v", evidence.ReasonTooLarge, what, rels)
}
