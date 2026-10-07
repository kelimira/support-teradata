package rules_test

import (
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

func env(ordinal uint64, minute int, ops ...evidence.Operation) evidence.Envelope {
	e := evidence.Envelope{
		SourceID: "s", Lineage: "1",
		Commit:     evidence.Position{Ordinal: ordinal, Raw: "0/" + string(rune('A'+ordinal))},
		CommitTime: evidence.NewTimestamp(time.Date(2026, 8, 19, 2, minute, 0, 0, time.UTC)),
	}
	for i, op := range ops {
		e.Changes = append(e.Changes, evidence.Change{Seq: i, Operation: op, Schema: "public", Table: "orders"})
	}
	return e
}

// The span must bound only the transactions that actually destroyed something.
// Ordinary traffic before and after must not widen it, or a recovery operator is
// pointed at a clean transaction.
func TestTheSpanCoversOnlyDestructiveTransactions(t *testing.T) {
	o := rules.Observe([]evidence.Envelope{
		env(1, 0, evidence.OpInsert),
		env(2, 5, evidence.OpDelete),
		env(3, 10, evidence.OpUpdate),
		env(4, 15, evidence.OpTruncate),
		env(5, 20, evidence.OpInsert),
	})

	if o.Transactions != 2 {
		t.Errorf("destructive transactions is %d, expected 2", o.Transactions)
	}
	if o.FirstDestructive == nil || !strings.Contains(o.FirstDestructive.CommitTime, "02:05") {
		t.Errorf("first destructive is %+v, expected the 02:05 delete", o.FirstDestructive)
	}
	if o.LastDestructive == nil || !strings.Contains(o.LastDestructive.CommitTime, "02:15") {
		t.Errorf("last destructive is %+v, expected the 02:15 truncate", o.LastDestructive)
	}
	if len(o.EvidenceIDs) != 2 {
		t.Errorf("evidence ids is %v, expected two", o.EvidenceIDs)
	}
}

// Commit order, not delivery order. A replay that presents the same transactions
// in a different sequence must report the same span, or the finding changes
// depending on how it was read.
func TestTheSpanIsIndependentOfDeliveryOrder(t *testing.T) {
	forward := []evidence.Envelope{
		env(1, 0, evidence.OpDelete),
		env(2, 5, evidence.OpInsert),
		env(3, 10, evidence.OpDelete),
	}
	shuffled := []evidence.Envelope{forward[2], forward[0], forward[1]}

	a, b := rules.Observe(forward), rules.Observe(shuffled)
	if a.FirstDestructive.CommitTime != b.FirstDestructive.CommitTime {
		t.Errorf("delivery order changed the first destructive transaction: %s vs %s",
			a.FirstDestructive.CommitTime, b.FirstDestructive.CommitTime)
	}
	if a.LastDestructive.CommitTime != b.LastDestructive.CommitTime {
		t.Errorf("delivery order changed the last destructive transaction: %s vs %s",
			a.LastDestructive.CommitTime, b.LastDestructive.CommitTime)
	}
}

// A quiet stream has no span, and an empty one is not a span at zero.
func TestAStreamWithNoDestructionHasNoSpan(t *testing.T) {
	o := rules.Observe([]evidence.Envelope{env(1, 0, evidence.OpInsert), env(2, 5, evidence.OpUpdate)})
	if o.Transactions != 0 || o.FirstDestructive != nil || o.LastDestructive != nil {
		t.Errorf("a quiet stream produced a span: %+v", o)
	}
}

// A partial list must say it is partial. A finding that inlines the first two
// hundred ids of a million-transaction campaign and does not say so invites the
// reader to believe the campaign was two hundred transactions long.
func TestATruncatedEvidenceListSaysSo(t *testing.T) {
	var many []evidence.Envelope
	for i := 0; i < 500; i++ {
		many = append(many, env(uint64(i+1), i%60, evidence.OpDelete))
	}

	o := rules.Observe(many)
	if o.Transactions != 500 {
		t.Errorf("destructive transactions is %d, expected 500", o.Transactions)
	}
	if len(o.EvidenceIDs) >= 500 {
		t.Errorf("all %d ids were inlined; a finding nobody can read is not a finding", len(o.EvidenceIDs))
	}
	if !o.Truncated {
		t.Error("the evidence list is partial and does not say so")
	}
}

// The report must not let "where destruction was seen" be read as "where the
// attack began". No estimator is wired, and the fixtures that would grade one are
// broken — claiming an onset here would be a guess wearing the clothes of a
// reading.
func TestTheReportRefusesToClaimAnOnset(t *testing.T) {
	f := rules.Evaluate(withTables(), rules.DefaultConfig()).
		WithObserved([]evidence.Envelope{env(1, 0, evidence.OpDelete), env(2, 5, evidence.OpDelete)})

	r := rules.Report(f)
	if !strings.Contains(r, "destruction observed") {
		t.Fatalf("the report omits the observed span:\n%s", r)
	}
	if !strings.Contains(r, "not where it began") {
		t.Errorf("the report does not disclaim the onset reading:\n%s", r)
	}
}

// A feature set alone cannot supply the span, and the finding must not invent one.
func TestAFindingWithoutEnvelopesCarriesNoSpan(t *testing.T) {
	if f := rules.Evaluate(withTables(), rules.DefaultConfig()); f.Observed != nil {
		t.Errorf("a finding built from features alone carried an observed span: %+v", f.Observed)
	}
}

// The commit before the first destructive one, in commit order, is a fact read
// off the stream: the transaction a restore that undoes everything observed
// would stop at. Ordinary traffic after the destruction is counted, because a
// restore to that point gives it up too.
func TestTheLastCommitBeforeTheDestructionIsItsPredecessor(t *testing.T) {
	o := rules.Observe([]evidence.Envelope{
		env(4, 15, evidence.OpTruncate),
		env(1, 0, evidence.OpInsert),
		env(3, 10, evidence.OpDelete),
		env(2, 5, evidence.OpUpdate),
		env(5, 20, evidence.OpInsert),
	})
	if o.LastCommitBefore == nil {
		t.Fatal("no last commit before, with two transactions ahead of the first delete")
	}
	if got, want := o.LastCommitBefore.CommitPosition, "0/C"; got != want {
		t.Errorf("last commit before is %s, want %s: the transaction just before the delete in commit order", got, want)
	}
	if !strings.Contains(o.LastCommitBefore.CommitTime, "02:05") {
		t.Errorf("last commit before carries time %s, want 02:05", o.LastCommitBefore.CommitTime)
	}
	if o.TransactionsAfterLastCommitBefore == nil || *o.TransactionsAfterLastCommitBefore != 3 {
		t.Errorf("transactions after = %v, want 3: the delete, the truncate and the insert after them", o.TransactionsAfterLastCommitBefore)
	}
	if !strings.Contains(o.FirstDestructive.CommitTime, "02:10") || !strings.Contains(o.LastDestructive.CommitTime, "02:15") {
		t.Errorf("the predecessor moved the span: %+v .. %+v", o.FirstDestructive, o.LastDestructive)
	}
}

// When destruction opens the window, nothing inside it precedes it: the field
// stays absent until the window's own start is supplied, and then it is that.
func TestDestructionOpeningTheWindowIsPrecededByTheWindowStart(t *testing.T) {
	envelopes := []evidence.Envelope{env(7, 0, evidence.OpDelete), env(8, 5, evidence.OpInsert)}
	o := rules.Observe(envelopes)
	if o.LastCommitBefore != nil || o.TransactionsAfterLastCommitBefore != nil {
		t.Fatalf("a window-opening delete claimed a predecessor inside the window: %+v", o)
	}

	o.PrecededBy(nil, len(envelopes))
	if o.LastCommitBefore != nil || o.TransactionsAfterLastCommitBefore != nil {
		t.Errorf("nothing committed before the window, and a predecessor appeared: %+v", o.LastCommitBefore)
	}

	start := rules.Point{CommitPosition: "0/F"}
	o.PrecededBy(&start, len(envelopes))
	if o.LastCommitBefore == nil || *o.LastCommitBefore != start {
		t.Fatalf("last commit before = %+v, want the window start %+v", o.LastCommitBefore, start)
	}
	if !o.StartsAt(start) {
		t.Error("StartsAt does not recognise the window start it was given")
	}
	if *o.TransactionsAfterLastCommitBefore != 2 {
		t.Errorf("transactions after = %d, want every transaction in the window", *o.TransactionsAfterLastCommitBefore)
	}

	// A span that already has a predecessor keeps it.
	inner := rules.Observe([]evidence.Envelope{env(1, 0, evidence.OpInsert), env(2, 5, evidence.OpDelete)})
	before := *inner.LastCommitBefore
	inner.PrecededBy(&start, 2)
	if *inner.LastCommitBefore != before || inner.StartsAt(start) {
		t.Errorf("the window start replaced a predecessor inside the window: %+v", inner.LastCommitBefore)
	}
}

// Destructive marks exactly what is in some finding's evidence: deletes and
// truncates always, rewrites only of a relation a raised overwrite finding is
// about, and commits a corruption verdict named only when that finding exists.
func TestDestructiveMarksOnlyTheFindingsEvidence(t *testing.T) {
	other := env(4, 15, evidence.OpUpdate)
	other.Changes[0].Table = "notes"
	envelopes := []evidence.Envelope{
		env(1, 0, evidence.OpInsert),
		env(2, 5, evidence.OpDelete),
		env(3, 10, evidence.OpUpdate),
		other,
		env(5, 20, evidence.OpInsert),
	}
	corrupted := []rules.CorruptedColumn{{Relation: "public.orders", Column: "doc", Values: 1, Commits: []uint64{5}}}

	got := rules.Destructive(envelopes, []rules.Finding{{Detector: rules.DetectorBulkDeletion, Verdict: rules.VerdictFinding}}, corrupted)
	if want := map[uint64]bool{2: true}; !equalSet(got, want) {
		t.Errorf("deletion only: %v, want %v", got, want)
	}

	got = rules.Destructive(envelopes, []rules.Finding{
		{Detector: rules.DetectorBulkDeletion, Verdict: rules.VerdictNoDestruction},
		{Detector: rules.DetectorBulkOverwrite, Verdict: rules.VerdictFinding, Relations: []string{"public.orders"}},
		{Detector: rules.DetectorCorruption, Verdict: rules.VerdictFinding},
	}, corrupted)
	if want := map[uint64]bool{2: true, 3: true, 5: true}; !equalSet(got, want) {
		t.Errorf("with overwrite and corruption: %v, want %v (the notes rewrite is no finding's evidence)", got, want)
	}
}

func equalSet(a, b map[uint64]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}
