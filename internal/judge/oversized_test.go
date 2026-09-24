package judge_test

import (
	"sort"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
)

// The budget and limit the counted fixtures claim: a 512 MiB task's.
var (
	fixtureLimit  int64 = 512 << 20
	fixtureBudget       = sizing.TaskBudget(512)
)

// counted is e as the decoder records a transaction past its budget: its
// changes counted per relation, and nothing else. HeldBytes is set as if each
// change had cost 500 KiB to hold, so that the fixture's handful of rows reads
// as the transaction of a few hundred thousand it stands in for.
func counted(e evidence.Envelope) evidence.Envelope {
	byRel := map[string]*evidence.RelationCount{}
	for _, c := range e.Changes {
		rel := c.Schema + "." + c.Table
		r := byRel[rel]
		if r == nil {
			r = &evidence.RelationCount{Schema: c.Schema, Table: c.Table, RelationOID: c.RelationOID}
			byRel[rel] = r
		}
		switch c.Operation {
		case evidence.OpInsert:
			r.Inserted++
		case evidence.OpUpdate:
			r.Updated++
		case evidence.OpDelete:
			r.Deleted++
		case evidence.OpTruncate:
			r.Truncated++
		}
		r.ValueBytes += 16
	}
	co := &evidence.CountsOnly{
		Reason: evidence.ReasonTooLarge, Changes: len(e.Changes),
		ValueBytes: int64(len(e.Changes)) * 16, HeldBytes: int64(len(e.Changes)) * 500 << 10,
		BudgetBytes: fixtureBudget, MemoryLimitBytes: fixtureLimit,
	}
	for _, r := range byRel {
		co.Relations = append(co.Relations, *r)
	}
	sort.Slice(co.Relations, func(i, j int) bool { return co.Relations[i].Relation() < co.Relations[j].Relation() })
	e.Changes, e.CountsOnly = nil, co
	return e
}

func countedAll(envs []evidence.Envelope) []evidence.Envelope {
	out := make([]evidence.Envelope, len(envs))
	for i, e := range envs {
		out[i] = counted(e)
	}
	return out
}

func find(fs []rules.Finding, detector string) *rules.Finding {
	for i := range fs {
		if fs[i].Detector == detector {
			return &fs[i]
		}
	}
	return nil
}

func check(f *rules.Finding, name string) *rules.Check {
	for i := range f.Checks {
		if f.Checks[i].Name == name {
			return &f.Checks[i]
		}
	}
	return nil
}

// 95% of orders deleted in a transaction too large to hold. The proportion
// needs only counts and a table size, so the finding fires exactly as it
// does held; what needed row identities says it did not run, and why; and the
// window carries the observation that says what happened and what size of
// task would have held it.
func TestAWindowJudgedFromCountsStillFindsTheDeletion(t *testing.T) {
	w := judge.Window{
		SourceID: "db-prod-01", Envelopes: countedAll(readScenario(t, "mal-01-mass-delete")),
		SizesBefore: map[string]int{"public.orders": 600}, ClosedBy: "idle 1m0s", Config: rules.DefaultConfig(),
	}
	w.Config.SizesAreCounts = true
	fs := judge.Findings(w)

	del := find(fs, rules.DetectorBulkDeletion)
	if del == nil || del.Verdict != rules.VerdictFinding || del.Severity != rules.SeverityHigh {
		t.Fatalf("the deletion finding from counts is %+v", del)
	}
	if del.RowsDeleted != 572 || del.Proportion < 0.95 || !del.ProportionKnown {
		t.Errorf("deleted %d rows at %.3f (known %v), want 572 at 0.953", del.RowsDeleted, del.Proportion, del.ProportionKnown)
	}
	refill := check(del, "delete-then-refill")
	if refill == nil || refill.Applied || refill.Suppresses || !strings.HasPrefix(refill.Reason, evidence.ReasonTooLarge) {
		t.Errorf("the refill check claims to have run over rows it could not name: %+v", refill)
	}
	later := check(del, "explained-by-later-activity")
	if later == nil || later.Applied || !strings.HasPrefix(later.Reason, evidence.ReasonTooLarge) {
		t.Errorf("review is not marked as unable to explain this finding: %+v", later)
	}

	o := find(fs, rules.DetectorOversizedTransaction)
	if o == nil {
		t.Fatal("no oversized-transaction observation")
	}
	if o.Verdict != rules.VerdictUndecidable || o.Severity != rules.SeverityNone || o.FindingID == "" || o.SourceID != "db-prod-01" {
		t.Errorf("observation is %s/%s id %q", o.Verdict, o.Severity, o.FindingID)
	}
	ov := o.Oversized
	if ov == nil || len(ov.Transactions) != 1 {
		t.Fatalf("observation carries %+v", ov)
	}
	tx := ov.Transactions[0]
	if tx.CommitPosition == "" || tx.CommitTime == "" || tx.Changes != 572 || tx.BytesSeen != 572*16 {
		t.Errorf("transaction reported as %+v", tx)
	}
	if len(tx.Relations) != 1 || tx.Relations[0].Relation != "public.orders" || tx.Relations[0].Deleted != 572 {
		t.Errorf("rows by relation are %+v", tx.Relations)
	}
	if ov.MemoryLimitBytes != fixtureLimit || ov.BudgetBytes != fixtureBudget {
		t.Errorf("limit %d budget %d, want %d and %d", ov.MemoryLimitBytes, ov.BudgetBytes, fixtureLimit, fixtureBudget)
	}
	if ov.RecommendedTaskMemoryMiB != 2048 {
		t.Errorf("recommended %d MiB for an estimated %d bytes held, want the 2048 MiB preset", ov.RecommendedTaskMemoryMiB, tx.HeldBytes)
	}
	if len(ov.RowsByRelation) != 1 || ov.RowsByRelation["public.orders"] != 572 || ov.BytesSeen != 572*16 {
		t.Errorf("rows by relation %v, bytes seen %d", ov.RowsByRelation, ov.BytesSeen)
	}
	if sizing.TaskBudget(ov.RecommendedTaskMemoryMiB) < tx.HeldBytes {
		t.Errorf("the recommended %d MiB task would not hold the transaction either", ov.RecommendedTaskMemoryMiB)
	}
	if o.Observed == nil || o.Observed.FirstDestructive == nil || o.Observed.FirstDestructive.CommitPosition != tx.CommitPosition {
		t.Errorf("observed = %+v", o.Observed)
	}

	// Same window, same bytes: the observation has a stable identity.
	if again := find(judge.Findings(w), rules.DetectorOversizedTransaction); again.FindingID != o.FindingID {
		t.Error("the same window produced two different observation ids")
	}
}

// Counts never buy suppression. ben-12 empties a table and reloads it in a
// later transaction, which held is suppressed as a reload. Counted, which
// rows came back cannot be shown, so it stands as a finding and says why.
func TestCountsNeverExplainADeletionAway(t *testing.T) {
	envs := readScenario(t, "ben-12-etl-reload-later-transaction")
	sizes := map[string]int{}
	for _, e := range envs {
		for _, c := range e.Changes {
			sizes[c.Schema+"."+c.Table] = 1000
		}
	}
	w := judge.Window{SourceID: "db", Envelopes: envs, SizesBefore: sizes, Config: rules.DefaultConfig()}
	w.Config.SizesAreCounts = true
	if f := find(judge.Findings(w), rules.DetectorBulkDeletion); f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("held, ben-12 is %s; the premise of this test is that it is suppressed", f.Verdict)
	}

	w.Envelopes = countedAll(envs)
	f := find(judge.Findings(w), rules.DetectorBulkDeletion)
	if f.Verdict == rules.VerdictSuppressed || len(f.SuppressedBy()) > 0 {
		t.Errorf("a window judged from counts was explained away: %s", f.Explanation)
	}
}

// THE NEGATIVE: a window with no counted transaction reports no observation,
// and its checks are the ones it always had.
func TestAnOrdinaryWindowHasNoOversizedObservation(t *testing.T) {
	w := judge.Window{
		SourceID: "db", Envelopes: readScenario(t, "mal-01-mass-delete"),
		SizesBefore: map[string]int{"public.orders": 600}, Config: rules.DefaultConfig(),
	}
	fs := judge.Findings(w)
	if o := find(fs, rules.DetectorOversizedTransaction); o != nil {
		t.Errorf("an ordinary window reported %+v", o)
	}
	del := find(fs, rules.DetectorBulkDeletion)
	if check(del, "explained-by-later-activity") != nil || !check(del, "delete-then-refill").Applied {
		t.Errorf("an ordinary window's checks changed: %+v", del.Checks)
	}
}
