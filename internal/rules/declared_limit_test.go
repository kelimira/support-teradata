package rules_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"

	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// unsized is destruction on a relation whose size nobody read: the ordinary case,
// measured -- proportion was not computable on any of twenty real captures without
// a catalog read. Everything below turns on a verdict being reachable here anyway.
func unsized(rows int) features.Set {
	return features.Set{
		Transactions: 4, Deletes: rows, DistinctSizes: 1, ModalSize: rows, ModalShare: 1,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: rows},
		},
	}
}

func limits(n int) rules.Config {
	c := rules.DefaultConfig()
	c.Limits = map[string]int{"public.orders": n}
	return c
}

// The point of the whole mechanism: a limit reaches a verdict with no denominator.
// Without it this window is undecidable, because nobody read the table's size.
func TestDeclaredLimitDecidesWithoutATableSize(t *testing.T) {
	if got := rules.Evaluate(unsized(900), rules.DefaultConfig()); got.Verdict != rules.VerdictUndecidable {
		t.Fatalf("precondition: verdict is %q, expected undecidable without a size", got.Verdict)
	}

	f := rules.Evaluate(unsized(900), limits(500))
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q, expected a finding: the customer declared 500 and 900 left", f.Verdict)
	}
	if f.Severity != rules.SeverityHigh {
		t.Errorf("severity is %q, expected high", f.Severity)
	}
	if !strings.Contains(f.Explanation, "declared limit of 500") {
		t.Errorf("explanation does not name the limit that was crossed: %q", f.Explanation)
	}
}

// A limit that held is not a limit that was never set, and neither is silence.
func TestDeclaredLimitDistinguishesHeldFromAbsent(t *testing.T) {
	held := check(t, rules.Evaluate(unsized(400), limits(500)), "declared-limit")
	if !held.Applied || held.Suppresses {
		t.Errorf("a limit that held should be applied and non-suppressing, got %+v", held)
	}

	absent := check(t, rules.Evaluate(unsized(400), rules.DefaultConfig()), "declared-limit")
	if absent.Applied {
		t.Errorf("a limit nobody configured must not report as applied, got %+v", absent)
	}
	if absent.Reason == "" {
		t.Error("an unapplied check must say why")
	}
}

// A limit raises; it never suppresses. Otherwise one relation sitting inside its
// limit would vouch for a relation that has none.
func TestDeclaredLimitNeverSuppresses(t *testing.T) {
	f := rules.Evaluate(unsized(400), limits(500))
	for _, name := range f.SuppressedBy() {
		if name == "declared-limit" {
			t.Error("declared-limit suppressed a finding; it must only raise")
		}
	}
}

// A reload removes and replaces. This file has already paid once for a verdict
// that took its severity from a relation it had just finished explaining.
//
// The window deliberately does NOT suppress: a second relation is destroyed and
// not repopulated, so refill cannot explain everything and the suppression branch
// never runs. Without that, this test passes on the suppression path and proves
// nothing about the limit -- which is exactly how it was written first, and a
// mutation dropping the Refilled skip survived it.
func TestDeclaredLimitIgnoresRepopulatedRelations(t *testing.T) {
	s := features.Set{
		Transactions: 4, Deletes: 910, DistinctSizes: 2, ModalSize: 10, ModalShare: 0.5,
		Relations:           []string{"public.orders", "public.sessions"},
		DestroyedRelations:  []string{"public.orders", "public.sessions"},
		UnrefilledRelations: []string{"public.sessions"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 900, Refilled: true},
			{Relation: "public.sessions", RowsDeleted: 10},
		},
	}
	if got := rules.Evaluate(s, rules.DefaultConfig()); len(got.SuppressedBy()) > 0 {
		t.Fatalf("precondition: this window must not suppress, or the test proves nothing (suppressed by %v)", got.SuppressedBy())
	}

	f := rules.Evaluate(s, limits(100))
	if f.Verdict == rules.VerdictFinding {
		t.Errorf("a repopulated relation spent its limit: %q -- %s", f.Verdict, f.Explanation)
	}
	if strings.Contains(f.Explanation, "declared limit") {
		t.Errorf("explanation cites a limit crossed by a reload: %q", f.Explanation)
	}
}

// The limit is the most they expect to lose, so losing exactly that is within it.
// A mutation turning > into >= survived until this existed.
func TestDeclaredLimitBoundaryIsWithin(t *testing.T) {
	if f := rules.Evaluate(unsized(500), limits(500)); f.Verdict == rules.VerdictFinding {
		t.Errorf("removing exactly the declared limit is within it: %q -- %s", f.Verdict, f.Explanation)
	}
	if f := rules.Evaluate(unsized(501), limits(500)); f.Verdict != rules.VerdictFinding {
		t.Errorf("one row past the limit is a finding, got %q", f.Verdict)
	}
}

// Rows created and destroyed in the same window were never stored data, so they
// cannot spend a limit meant to protect stored data.
func TestDeclaredLimitSubtractsChurn(t *testing.T) {
	s := unsized(900)
	s.Destroyed[0].RowsChurned = 600 // 300 of stored data actually left

	if f := rules.Evaluate(s, limits(500)); f.Verdict == rules.VerdictFinding {
		t.Errorf("churned rows spent the limit: %q — %s", f.Verdict, f.Explanation)
	}
}

// A truncate carries no row count. Saying so is not the same as saying the limit
// held, and the difference is the whole three-state discipline.
func TestDeclaredLimitCannotBoundATruncate(t *testing.T) {
	s := unsized(0)
	s.Deletes, s.Truncates = 0, 1
	s.Destroyed[0] = features.RelationDestruction{Relation: "public.orders", Truncated: true}

	c := check(t, rules.Evaluate(s, limits(500)), "declared-limit")
	if c.Applied {
		t.Errorf("a truncate has no row count to compare, so the check cannot apply: %+v", c)
	}
	if !strings.Contains(c.Reason, "truncate") {
		t.Errorf("the reason should say a truncate carries no row count, got %q", c.Reason)
	}
}

// Same window, same ruleset, same finding id -- a limit must not introduce a
// clock or a map iteration into the verdict.
func TestDeclaredLimitVerdictIsStable(t *testing.T) {
	a := rules.Evaluate(unsized(900), limits(500))
	b := rules.Evaluate(unsized(900), limits(500))
	if a.FindingID != b.FindingID || a.Explanation != b.Explanation {
		t.Errorf("replay is not byte-stable:\n a=%s %s\n b=%s %s", a.FindingID, a.Explanation, b.FindingID, b.Explanation)
	}
}

// A crossed limit must not render in a suppressor's vocabulary. Before Raises
// existed, "8000 rows against a limit of 500" printed as "not matched", which
// reads as the breach not having happened -- on the one line an operator most
// needs to be unambiguous, and on screen during the demo.
func TestDeclaredLimitRendersAsRaisedNotUnmatched(t *testing.T) {
	crossed := check(t, rules.Evaluate(unsized(900), limits(500)), "declared-limit")
	if !crossed.Raises {
		t.Error("a crossed limit must mark itself as raising, or it renders as 'not matched'")
	}
	if crossed.Suppresses {
		t.Error("a crossed limit raises; it must never also suppress")
	}

	for name, f := range map[string]rules.Finding{
		"within": rules.Evaluate(unsized(400), limits(500)),
		"absent": rules.Evaluate(unsized(400), rules.DefaultConfig()),
	} {
		if c := check(t, f, "declared-limit"); c.Raises {
			t.Errorf("%s limit must not report as raising: %+v", name, c)
		}
	}

	if got := rules.Report(rules.Evaluate(unsized(900), limits(500))); !strings.Contains(got, "EXCEEDED") {
		t.Errorf("the report does not mark a crossed limit as exceeded:\n%s", got)
	}
}

// THE EVASION THE REFILL DISCRIMINATOR USED TO GRANT.
//
// Deleting a table, putting every row back, and deleting it again left the rows
// gone and the window explained: refill was recorded on the way in and never
// revoked on the way out, so the relation looked fully repopulated and the
// declared limit was never consulted. The limit is the one check a customer
// controls directly, and a suppressor that outranks it silently is worse than no
// suppressor.
//
// Built from features.Compute rather than a literal Set, because the defect was
// in how the features were computed. A literal here would assert the fix while
// bypassing the code that had to change.
func TestDeleteRefillDeleteDoesNotSuppressACrossedLimit(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		txn(deletes(1000)...),
		txn(inserts(1000)...),
		txn(deletes(1000)...),
	}, nil)

	got := rules.Evaluate(f, limits(500))
	if got.Verdict != rules.VerdictFinding {
		t.Fatalf("verdict is %q, expected a finding: 1000 rows are gone against a declared limit of 500", got.Verdict)
	}
	if !strings.Contains(got.Explanation, "500") {
		t.Errorf("the explanation does not name the limit that was crossed: %s", got.Explanation)
	}
}

// The other half, so the test above cannot pass by breaking the suppressor.
func TestAReloadThatLeavesTheRowsInPlaceStillSuppresses(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		txn(deletes(1000)...),
		txn(inserts(1000)...),
	}, nil)

	if got := rules.Evaluate(f, limits(500)); got.Verdict != rules.VerdictSuppressed {
		t.Errorf("verdict is %q, expected suppressed: every deleted row was put back", got.Verdict)
	}
}

func txn(ops ...evidence.Change) evidence.Envelope {
	for i := range ops {
		ops[i].Seq = i
		ops[i].Schema, ops[i].Table = "public", "orders"
	}
	return evidence.Envelope{Changes: ops}
}

func rows(o evidence.Operation, count int) []evidence.Change {
	out := make([]evidence.Change, count)
	for i := range out {
		key := strconv.Itoa(i + 1)
		c := evidence.Change{Operation: o, Key: map[string]*string{"id": &key}}
		if o == evidence.OpInsert {
			c.New = map[string]*string{"id": &key}
		}
		out[i] = c
	}
	return out
}

func deletes(n int) []evidence.Change { return rows(evidence.OpDelete, n) }
func inserts(n int) []evidence.Change { return rows(evidence.OpInsert, n) }

// A ceiling crossed and explained by refill is not raised -- the refill wins,
// because a reload looks exactly like this -- but the record says so. It used
// to skip the relation in silence, and a customer asking why 5,000 rows past a
// limit of 500 produced nothing had no answer outside the source code.
func TestARefillExplainedBreachIsNamedNotRaised(t *testing.T) {
	// Fully refilled, so the window takes the suppression path -- the one
	// where the ceiling used to vanish without a word.
	f := features.Set{
		Transactions: 2, Deletes: 5000,
		Relations:          []string{"public.orders"},
		DestroyedRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 5000, TableSize: 6000, SizeKnown: true, Proportion: 0.83, Refilled: true},
		},
	}
	with := rules.Evaluate(f, rules.Config{Limits: map[string]int{"public.orders": 500}})
	without := rules.Evaluate(f, rules.Config{})
	if with.Verdict != without.Verdict || with.Severity != without.Severity {
		t.Fatalf("naming the overruled ceiling changed the verdict: %s/%s with, %s/%s without",
			with.Verdict, with.Severity, without.Verdict, without.Severity)
	}
	var c *rules.Check
	for i := range with.Checks {
		if with.Checks[i].Name == "declared-limit" {
			c = &with.Checks[i]
		}
	}
	if c == nil {
		t.Fatal("no declared-limit check on the finding")
	}
	if !c.Applied || c.Raises {
		t.Errorf("applied=%v raises=%v; the ceiling was considered and must not raise", c.Applied, c.Raises)
	}
	for _, want := range []string{"public.orders removed 5000 against a declared limit of 500", "explained by refill, not raised"} {
		if !strings.Contains(c.Detail, want) {
			t.Errorf("detail %q lacks %q", c.Detail, want)
		}
	}
}
