package judge_test

import (
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

func txn(ordinal uint64, xid string, minute int, ops ...evidence.Operation) evidence.Envelope {
	e := evidence.Envelope{
		SourceID: "db", Lineage: "1", TransactionRef: xid,
		Commit:     evidence.Position{Ordinal: ordinal, Raw: "0/" + xid},
		CommitTime: evidence.NewTimestamp(time.Date(2026, 10, 7, 9, minute, 0, 0, time.UTC)),
	}
	for i, op := range ops {
		e.Changes = append(e.Changes, evidence.Change{Seq: i, Operation: op, Schema: "public", Table: "orders"})
	}
	return e
}

func finding(t *testing.T, fs []rules.Finding, detector string) rules.Finding {
	t.Helper()
	for _, f := range fs {
		if f.Detector == detector {
			return f
		}
	}
	t.Fatalf("no %s finding in %d", detector, len(fs))
	return rules.Finding{}
}

// A window whose first transaction is the destruction reports the window's
// start as its last commit before, every transaction in the window as after
// it, and the same finding id it would have without the start: the field is
// context, never identity.
func TestAWindowOpeningWithDestructionIsPrecededByItsStart(t *testing.T) {
	w := judge.Window{
		SourceID: "db",
		Envelopes: []evidence.Envelope{
			txn(10, "700", 0, evidence.OpDelete, evidence.OpDelete),
			txn(11, "701", 1, evidence.OpInsert),
		},
		SizesBefore: map[string]int{"public.orders": 2},
		Config:      rules.DefaultConfig(),
	}
	without := finding(t, judge.Findings(w), rules.DetectorBulkDeletion)
	if without.Observed == nil || without.Observed.LastCommitBefore != nil {
		t.Fatalf("with no start, a window-opening delete has no predecessor: %+v", without.Observed)
	}

	start := rules.Point{CommitPosition: "0/699"}
	w.Start = &start
	with := finding(t, judge.Findings(w), rules.DetectorBulkDeletion)
	if with.Observed.LastCommitBefore == nil || *with.Observed.LastCommitBefore != start {
		t.Fatalf("last commit before = %+v, want the window start", with.Observed.LastCommitBefore)
	}
	if n := with.Observed.TransactionsAfterLastCommitBefore; n == nil || *n != 2 {
		t.Errorf("transactions after = %v, want 2", n)
	}
	if with.FindingID != without.FindingID {
		t.Errorf("the start changed the finding id: %s vs %s", with.FindingID, without.FindingID)
	}
}

// The corruption finding builds its span from the commits the verdict named,
// and its predecessor is read the same way: the commit before the first one.
func TestTheCorruptionSpanHasAPredecessorToo(t *testing.T) {
	w := judge.Window{
		SourceID: "db",
		Envelopes: []evidence.Envelope{
			txn(10, "700", 0, evidence.OpInsert),
			txn(11, "701", 1, evidence.OpUpdate),
			txn(12, "702", 2, evidence.OpInsert),
		},
		Config: rules.DefaultConfig(),
	}
	w.Config.Corrupted = []rules.CorruptedColumn{{Relation: "public.orders", Column: "doc", Values: 1, Commits: []uint64{11}}}
	start := rules.Point{CommitPosition: "0/699"}
	w.Start = &start

	c := finding(t, judge.Findings(w), rules.DetectorCorruption)
	if c.Observed == nil || c.Observed.LastCommitBefore == nil {
		t.Fatalf("no predecessor on the corruption span: %+v", c.Observed)
	}
	if got := *c.Observed.LastCommitBefore; got.TransactionRef != "700" || got.CommitPosition != "0/700" {
		t.Errorf("last commit before = %+v, want transaction 700, not the window start", got)
	}
	if n := c.Observed.TransactionsAfterLastCommitBefore; n == nil || *n != 2 {
		t.Errorf("transactions after = %v, want 2", n)
	}
}

// When the primary's clock stepped back, commit time and log order disagree.
// The corruption finding reads the window in the same commit order as its
// siblings, so both name the same last commit before, here the window start.
func TestEveryFindingOfAWindowNamesTheSameLastCommitBefore(t *testing.T) {
	w := judge.Window{
		SourceID: "db",
		Envelopes: []evidence.Envelope{
			txn(10, "700", 5, evidence.OpInsert),
			txn(11, "701", 1, evidence.OpDelete, evidence.OpDelete),
		},
		SizesBefore: map[string]int{"public.orders": 2},
		Config:      rules.DefaultConfig(),
	}
	w.Config.Corrupted = []rules.CorruptedColumn{{Relation: "public.orders", Column: "doc", Values: 1, Commits: []uint64{11}}}
	start := rules.Point{CommitPosition: "0/699"}
	w.Start = &start

	fs := judge.Findings(w)
	deletion := finding(t, fs, rules.DetectorBulkDeletion)
	corruption := finding(t, fs, rules.DetectorCorruption)
	if deletion.Observed == nil || deletion.Observed.LastCommitBefore == nil {
		t.Fatalf("deletion has no last commit before: %+v", deletion.Observed)
	}
	if corruption.Observed == nil || corruption.Observed.LastCommitBefore == nil {
		t.Fatalf("corruption has no last commit before: %+v", corruption.Observed)
	}
	if *corruption.Observed.LastCommitBefore != *deletion.Observed.LastCommitBefore {
		t.Errorf("corruption names %+v, deletion names %+v", *corruption.Observed.LastCommitBefore, *deletion.Observed.LastCommitBefore)
	}
}
