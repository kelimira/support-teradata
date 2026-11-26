package rules_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

var day0 = time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)

// queue is the shape behind every one of dev catalog's 97 false findings: a
// lease table of three rows, emptied and refilled with NEW keys each window, so
// refill matching cannot see it and 100% of the relation is gone every time.
func queue(stored int) features.RelationDestruction {
	return features.RelationDestruction{Relation: "catalog.leases", RowsDeleted: stored + 12, RowsChurned: 12,
		TableSize: 3, SizeKnown: true, Proportion: 1}
}

func windowOf(ds ...features.RelationDestruction) features.Set {
	s := features.Set{ProportionKnown: true, ProportionCoverage: 1}
	for _, d := range ds {
		s.Deletes += d.RowsDeleted
		s.Relations = append(s.Relations, d.Relation)
		s.DestroyedRelations = append(s.DestroyedRelations, d.Relation)
		if !d.Refilled {
			s.UnrefilledRelations = append(s.UnrefilledRelations, d.Relation)
		}
		s.Destroyed = append(s.Destroyed, d)
		if d.Proportion > s.Proportion {
			s.Proportion = d.Proportion
		}
	}
	return s
}

// learned is a profile that watched the lease queue empty in every one of n
// windows, losing at most maxStored stored rows, over a 14-day period.
func learned(t *testing.T, n, maxStored int) *rules.Profile {
	t.Helper()
	p := rules.NewProfile(rules.DefaultLearnFor)
	cfg := counted()
	for i := 0; i < n; i++ {
		stored := 1 + i%maxStored
		if i == 0 {
			stored = maxStored
		}
		f := rules.Evaluate(windowOf(queue(stored)), cfg)
		if !p.Observe(f, uint64(i+1), day0.Add(time.Duration(i)*time.Hour), cfg.ProportionThreshold) {
			t.Fatalf("window %d was not learned", i)
		}
	}
	return p
}

func enforcing(p *rules.Profile) rules.Config {
	cfg := counted()
	cfg.Profile = p
	return cfg
}

func TestWithoutAProfileARoutineQueueEmptyingIsAHighFinding(t *testing.T) {
	f := rules.Evaluate(windowOf(queue(3)), counted())
	if f.Verdict != rules.VerdictFinding || f.Severity != rules.SeverityHigh {
		t.Fatalf("this is the measured false positive and the test that it exists: %s %s", f.Verdict, f.Explanation)
	}
}

func TestALearnedQueueEmptyingIsSuppressedAndSaysWhy(t *testing.T) {
	f := rules.Evaluate(windowOf(queue(3)), enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("verdict %q: %s", f.Verdict, f.Explanation)
	}
	c := check(t, f, "learned-turnover")
	if !c.Suppresses || !strings.Contains(c.Detail, "catalog.leases routinely empties (14 of 20 learned windows)") {
		t.Errorf("a suppression must explain itself (invariant 7): %+v", c)
	}
	// The explanation is read by a security lead, not an engineer: plain words,
	// the learning dates, and the numbers that make it checkable.
	want := "No alert. 15 rows deleted, 12 of them added in the same monitoring window. This is normal for this database, learned from its own activity from 1 Oct 2026 to 15 Oct 2026." +
		" catalog.leases: most of it was deleted 14 times while learning, never more than 3 rows at one time; this time 3." +
		" A loss of more than 2 times the most seen while learning is checked as usual."
	if f.Explanation != want {
		t.Errorf("explanation =\n%s\nwant\n%s", f.Explanation, want)
	}
	if strings.Contains(f.Explanation, "learned-turnover") || strings.Contains(f.Explanation, "repopulated") || strings.Contains(f.Explanation, "Quell") {
		t.Errorf("the explanation uses engineering words: %s", f.Explanation)
	}
}

func TestALearnedQueueLosingFarMoreThanItsMaximumStillFires(t *testing.T) {
	f := rules.Evaluate(windowOf(queue(7)), enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictFinding || f.Severity != rules.SeverityHigh {
		t.Fatalf("7 stored rows against a learned maximum of 3 was explained away: %s %s", f.Verdict, f.Explanation)
	}
	if c := check(t, f, "learned-turnover"); c.Suppresses || !strings.Contains(c.Detail, "more than 2 times its learned maximum of 3") {
		t.Errorf("the check does not say why it declined: %+v", c)
	}
}

func TestARelationEmptiedTooRarelyIsNotLearned(t *testing.T) {
	f := rules.Evaluate(windowOf(queue(3)), enforcing(learned(t, 2, 3)))
	if f.Verdict != rules.VerdictFinding {
		t.Fatalf("two emptyings were taken as a habit: %s", f.Explanation)
	}
}

// The converse that stops the profile being a hole: an attacker cannot hide a
// wipe of a real table behind a queue that routinely empties.
func TestAWipeBesideALearnedQueueStillFiresOnTheWipe(t *testing.T) {
	orders := features.RelationDestruction{Relation: "public.orders", RowsDeleted: 950, TableSize: 1000, SizeKnown: true, Proportion: 0.95}
	f := rules.Evaluate(windowOf(queue(3), orders), enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictFinding || f.Severity != rules.SeverityHigh {
		t.Fatalf("a wipe beside a learned queue was not reported: %s %s", f.Verdict, f.Explanation)
	}
	if !strings.Contains(f.Explanation, "95.0%") || strings.Contains(f.Explanation, "100.0%") {
		t.Errorf("the finding should be judged on orders, not on the queue it explained: %s", f.Explanation)
	}
}

func TestADeclaredLimitWinsOverALearnedProfile(t *testing.T) {
	cfg := enforcing(learned(t, 20, 3))
	cfg.Limits = map[string]int{"catalog.leases": 1}
	f := rules.Evaluate(windowOf(queue(3)), cfg)
	if f.Verdict != rules.VerdictFinding {
		t.Fatalf("an inferred ceiling overruled one the customer stated: %s", f.Explanation)
	}
}

func TestAProfileChangesTheFindingIdentity(t *testing.T) {
	orders := features.RelationDestruction{Relation: "public.orders", RowsDeleted: 950, TableSize: 1000, SizeKnown: true, Proportion: 0.95}
	s := windowOf(queue(3), orders)
	without := rules.Evaluate(s, counted()).WithIdentity("src")
	with := rules.Evaluate(s, enforcing(learned(t, 20, 3))).WithIdentity("src")
	if without.FindingID == with.FindingID {
		t.Error("two findings that print different reasons share one id")
	}
}

func TestObserveLearnsOnlyTheLearningPeriodAndEachWindowOnce(t *testing.T) {
	p := rules.NewProfile(48 * time.Hour)
	f := rules.Evaluate(windowOf(queue(3)), counted())
	thr := rules.DefaultConfig().ProportionThreshold

	if p.Enforcing(day0) {
		t.Fatal("a profile that has learned nothing enforces")
	}
	if !p.Observe(f, 10, day0, thr) {
		t.Fatal("the first window was not learned")
	}
	if p.Observe(f, 10, day0.Add(time.Hour), thr) || p.Observe(f, 9, day0.Add(time.Hour), thr) {
		t.Error("a window re-judged after a restart was learned twice (invariant 3)")
	}
	if !p.Observe(f, 11, day0.Add(47*time.Hour), thr) {
		t.Error("a window inside the period was not learned")
	}
	if p.Enforcing(day0.Add(47*time.Hour)) || !p.Enforcing(day0.Add(48*time.Hour)) {
		t.Error("enforcement does not begin exactly when learning ends")
	}
	if p.Observe(f, 12, day0.Add(48*time.Hour), thr) || !p.Frozen {
		t.Error("a window at the end of the period was learned: the profile must freeze")
	}
	// Commit times are not strictly ordered: a later window can carry an
	// earlier time. It must not reopen learning on a frozen profile.
	if p.Observe(f, 13, day0.Add(47*time.Hour), thr) || !p.Enforcing(day0.Add(47*time.Hour)) {
		t.Error("an out-of-order commit time reopened learning after the freeze")
	}
	if p.Relearn(30 * 24 * time.Hour) {
		t.Error("a frozen profile accepted a new learning period")
	}
	r := p.Relations["catalog.leases"]
	if r == nil || r.Windows != 2 || r.Emptied != 2 || r.MaxStored != 3 {
		t.Errorf("learned %+v, want 2 windows, 2 emptied, max 3", r)
	}
}

func TestObserveIgnoresWhatIsAlreadyExplained(t *testing.T) {
	p := rules.NewProfile(rules.DefaultLearnFor)
	refilled := features.RelationDestruction{Relation: "etl.stage", RowsDeleted: 500, TableSize: 500, SizeKnown: true, Proportion: 1, Refilled: true}
	truncated := features.RelationDestruction{Relation: "etl.scratch", Truncated: true, TableSize: 10, SizeKnown: true, Proportion: 1}
	churnOnly := features.RelationDestruction{Relation: "app.tmp", RowsDeleted: 40, RowsChurned: 40, TableSize: 5, SizeKnown: true}
	f := rules.Evaluate(windowOf(refilled, truncated, churnOnly), counted())
	p.Observe(f, 1, day0, 0.6)
	if len(p.Relations) != 0 {
		t.Errorf("learned %v; a refill, a truncate and pure churn say nothing about stored rows", p.Relations)
	}
}

func TestAProfileSurvivesARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profile.json")
	if p, err := rules.LoadProfile(path); p != nil || err != nil {
		t.Fatalf("a missing profile is a fresh start, got %v %v", p, err)
	}
	p := learned(t, 5, 3)
	if err := p.Save(path); err != nil {
		t.Fatal(err)
	}
	q, err := rules.LoadProfile(path)
	if err != nil {
		t.Fatal(err)
	}
	if q.Windows != 5 || q.Through != 5 || !q.Until.Equal(p.Until) || *q.Relations["catalog.leases"] != *p.Relations["catalog.leases"] {
		t.Errorf("round trip changed the profile: %+v", q)
	}
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Error("the temporary file was left behind")
	}
	if err := os.WriteFile(path, []byte(`{"version":99}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := rules.LoadProfile(path); err == nil {
		t.Error("a profile of an unknown version was accepted")
	}
}

// THE KNOWN LIMIT, pinned so nobody mistakes it for coverage: an attack that
// happens three times during the learning period is learned as a habit, and
// the fourth, within twice the size, is explained away. This is what a UAT
// agent running staged attacks would learn. A learning period is only as
// clean as the traffic it watched; see rules.md §6.7.2.
func TestAttacksDuringLearningAreLearnedAsAHabit(t *testing.T) {
	wipe := features.RelationDestruction{Relation: "ops.audit_log", RowsDeleted: 18000, TableSize: 20000, SizeKnown: true, Proportion: 0.9}
	p := rules.NewProfile(rules.DefaultLearnFor)
	cfg := counted()
	for i := range 3 {
		p.Observe(rules.Evaluate(windowOf(wipe), cfg), uint64(i+1), day0.Add(time.Duration(i)*24*time.Hour), cfg.ProportionThreshold)
	}
	f := rules.Evaluate(windowOf(wipe), enforcing(p))
	if f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("the limit this test documents no longer holds (%s); update rules.md §6.7.2", f.Verdict)
	}
}

func TestALearnedRelationThatLostLittleIsBelowThresholdNotSuppressed(t *testing.T) {
	small := features.RelationDestruction{Relation: "catalog.leases", RowsDeleted: 1, TableSize: 100, SizeKnown: true, Proportion: 0.01}
	f := rules.Evaluate(windowOf(small), enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictBelowThreshold {
		t.Fatalf("verdict %q; ordinary traffic must not be counted as a suppression: %s", f.Verdict, f.Explanation)
	}
}

func TestTheCeilingIsInclusive(t *testing.T) {
	p := learned(t, 20, 3)
	if f := rules.Evaluate(windowOf(queue(6)), enforcing(p)); f.Verdict != rules.VerdictSuppressed {
		t.Errorf("exactly twice the learned maximum was not explained: %s", f.Explanation)
	}
	if f := rules.Evaluate(windowOf(queue(7)), enforcing(p)); f.Verdict != rules.VerdictFinding {
		t.Errorf("one past twice the learned maximum was explained: %s", f.Explanation)
	}
}

func TestATruncateOfALearnedRelationIsNotExplained(t *testing.T) {
	trunc := features.RelationDestruction{Relation: "catalog.leases", Truncated: true, TableSize: 3, SizeKnown: true, Proportion: 1}
	s := windowOf(trunc)
	s.Truncates = 1
	f := rules.Evaluate(s, enforcing(learned(t, 20, 3)))
	if f.Verdict == rules.VerdictSuppressed {
		t.Fatalf("a truncate carries no count, so no learned ceiling can bound it: %s", f.Explanation)
	}
	if c := check(t, f, "learned-turnover"); !strings.Contains(c.Detail, "carried no row count") {
		t.Errorf("the check does not say why it declined: %+v", c)
	}
}

// An unsized queue the profile explained must not make a sized wipe beside it
// undecidable.
func TestAnUnsizedLearnedQueueDoesNotHideASizedWipe(t *testing.T) {
	q := queue(3)
	q.SizeKnown, q.TableSize, q.Proportion = false, 0, 0
	orders := features.RelationDestruction{Relation: "public.orders", RowsDeleted: 950, TableSize: 1000, SizeKnown: true, Proportion: 0.95}
	s := windowOf(q, orders)
	s.ProportionKnown, s.ProportionCoverage = false, 0.5
	f := rules.Evaluate(s, enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictFinding || f.Severity != rules.SeverityHigh {
		t.Fatalf("verdict %s %s: %s", f.Verdict, f.Severity, f.Explanation)
	}
}

func TestALearnedQueueBesideAReloadIsSuppressedByBoth(t *testing.T) {
	stage := features.RelationDestruction{Relation: "etl.stage", RowsDeleted: 500, TableSize: 500, SizeKnown: true, Proportion: 1, Refilled: true}
	s := windowOf(queue(3), stage)
	s.RefillRatio = 0.95
	f := rules.Evaluate(s, enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("verdict %q: %s", f.Verdict, f.Explanation)
	}
	if got := f.SuppressedBy(); len(got) != 2 {
		t.Errorf("suppressed by %v, want both the refill and the learned turnover", got)
	}
	if !strings.Contains(f.Explanation, "etl.stage: refilled in the same monitoring window, which is a reload.") {
		t.Errorf("the reload is not explained: %s", f.Explanation)
	}
}

func TestALearningProfileTakesANewPeriod(t *testing.T) {
	p := learned(t, 5, 3)
	if !p.Relearn(30*24*time.Hour) || !p.Until.Equal(p.Since.Add(30*24*time.Hour)) {
		t.Errorf("a learning profile did not take the new period: until %s", p.Until)
	}
}

// The case dev catalog actually produced: the queue is learned and subtracted,
// and the rest of the window is small. The verdict is below_threshold, and it
// must still say why the queue was not counted.
func TestABelowThresholdVerdictSaysWhyTheLearnedQueueWasNotCounted(t *testing.T) {
	orders := features.RelationDestruction{Relation: "public.orders", RowsDeleted: 10, TableSize: 1000, SizeKnown: true, Proportion: 0.01}
	f := rules.Evaluate(windowOf(queue(3), orders), enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictBelowThreshold {
		t.Fatalf("verdict %q: %s", f.Verdict, f.Explanation)
	}
	if !strings.Contains(f.Explanation, "1.0% of any one observed relation") ||
		!strings.Contains(f.Explanation, "Not counted: tables this database empties as part of normal work, learned from 1 Oct 2026 to 15 Oct 2026. catalog.leases: most of it was deleted 14 times") {
		t.Errorf("the learned queue is not explained: %s", f.Explanation)
	}
	if strings.Contains(f.Explanation, "public.orders: most") {
		t.Errorf("a table that was not learned is described as learned: %s", f.Explanation)
	}
}

// A truncated table that was refilled beside a learned queue: the explanation
// keeps the truncate and does not claim the removed rows came back.
func TestALearnedQueueBesideATruncateAndRefillKeepsTheTruncate(t *testing.T) {
	stage := features.RelationDestruction{Relation: "etl.stage", Truncated: true, Refilled: true}
	s := windowOf(queue(3), stage)
	s.RefillRatio = 1
	f := rules.Evaluate(s, enforcing(learned(t, 20, 3)))
	if f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("verdict %q: %s", f.Verdict, f.Explanation)
	}
	if !strings.Contains(f.Explanation, ", and 1 table truncated.") ||
		!strings.Contains(f.Explanation, "etl.stage: refilled in the same monitoring window, which is a reload.") ||
		strings.Contains(f.Explanation, "put back") {
		t.Errorf("the truncate is hidden or overstated: %s", f.Explanation)
	}
}

// A version 1 profile may have started its period at a window from before the
// agent was upgraded, so it is refused and learning starts again.
func TestAVersionOneProfileIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ledger.profile")
	if err := os.WriteFile(path, []byte(`{"version":1,"windows":1,"frozen":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if p, err := rules.LoadProfile(path); p != nil || err == nil || !strings.Contains(err.Error(), "version 1, want 2") {
		t.Fatalf("LoadProfile = %+v, %v; want the version 1 file refused", p, err)
	}
}
