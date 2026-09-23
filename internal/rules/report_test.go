package rules_test

import (
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/enrich"

	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

func withTables() features.Set {
	s := destructive()
	s.Destroyed = []features.RelationDestruction{
		{Relation: "public.orders", RowsDeleted: 572, TableSize: 600, SizeKnown: true, Proportion: 0.953},
	}
	return s
}

// The report is what a person reads at 3am. It must name the relation, the
// denominator, and the share — a bare row count is the thing the design calls
// "not a signal".
func TestTheReportNamesTheRelationAndItsDenominator(t *testing.T) {
	r := rules.Report(rules.Evaluate(withTables(), rules.DefaultConfig()))
	for _, want := range []string{"public.orders", "572", "600", "95.3%"} {
		if !strings.Contains(r, want) {
			t.Errorf("the report never shows %q:\n%s", want, r)
		}
	}
}

// An unknown denominator must read as unknown, never as zero. A stream carries no
// catalog, so this is the common case and the one most likely to mislead.
func TestTheReportDistinguishesAnUnknownDenominatorFromZero(t *testing.T) {
	s := withTables()
	s.Destroyed = []features.RelationDestruction{
		{Relation: "public.secrets", RowsDeleted: 50000, SizeKnown: false},
	}
	s.ProportionKnown, s.ProportionCoverage = false, 0

	r := rules.Report(rules.Evaluate(s, rules.DefaultConfig()))
	if !strings.Contains(r, "unknown") {
		t.Errorf("an unresolved denominator is not shown as unknown:\n%s", r)
	}
	if strings.Contains(r, "0.0%") {
		t.Errorf("an unresolved denominator was rendered as a share of zero:\n%s", r)
	}
}

// Every discriminator appears, including ones that did not fire and ones that
// could not run. A check visible only when it fires makes a missing finding
// indistinguishable from one that was never generated — and the design calls this
// section "what earns trust after the first false positive".
func TestTheReportAlwaysShowsWhatWasConsidered(t *testing.T) {
	r := rules.Report(rules.Evaluate(withTables(), rules.DefaultConfig()))
	if !strings.Contains(r, "benign patterns checked") {
		t.Fatalf("the report omits what was considered:\n%s", r)
	}
	for _, name := range []string{"delete-then-refill", "batch-quantisation"} {
		if !strings.Contains(r, name) {
			t.Errorf("%s does not appear in the report:\n%s", name, r)
		}
	}
	if !strings.Contains(r, "not applicable") {
		t.Errorf("a check that could not run is not marked as such:\n%s", r)
	}
}

// A finding id must be a function of the evidence, not of the clock. Replaying
// the same window has to produce the same id, or deduplication and
// cross-reference both break.
func TestTheFindingIdIsStableAcrossReplays(t *testing.T) {
	a := rules.Evaluate(withTables(), rules.DefaultConfig()).WithIdentity("db-1")
	b := rules.Evaluate(withTables(), rules.DefaultConfig()).WithIdentity("db-1")
	if a.FindingID == "" {
		t.Fatal("no finding id was produced")
	}
	if a.FindingID != b.FindingID {
		t.Errorf("the same evidence produced two ids: %s and %s", a.FindingID, b.FindingID)
	}

	// The same destruction on a different database is a different finding.
	if c := rules.Evaluate(withTables(), rules.DefaultConfig()).WithIdentity("db-2"); c.FindingID == a.FindingID {
		t.Error("two sources produced the same finding id")
	}

	// And different destruction is a different finding.
	other := withTables()
	other.Destroyed[0].RowsDeleted = 999
	if d := rules.Evaluate(other, rules.DefaultConfig()).WithIdentity("db-1"); d.FindingID == a.FindingID {
		t.Error("different destruction produced the same finding id")
	}
}

// A verdict of "no finding" still reports what was destroyed. The recovery
// boundary is consumed independently of detection, so a suppressed record that
// drops its evidence is useless to the half of the product that needs it.
func TestASuppressedFindingStillReportsWhatWasDestroyed(t *testing.T) {
	s := withTables()
	s.UnrefilledRelations, s.RefillRatio = nil, 1.0
	s.Destroyed[0].Refilled = true

	f := rules.Evaluate(s, rules.DefaultConfig())
	if f.Verdict != rules.VerdictSuppressed {
		t.Fatalf("verdict is %q", f.Verdict)
	}
	r := rules.Report(f)
	if !strings.Contains(r, "public.orders") || !strings.Contains(r, "572") {
		t.Errorf("a suppressed finding dropped the evidence it observed:\n%s", r)
	}
}

// A GAP IS PART OF A FINDING'S IDENTITY.
//
// Measured before the fix: a window with one row deleted, with and without a
// 1,000-row silent collapse beside it, produced the SAME finding id — same
// verdict, same tables — while exiting 0 and 3. Deduplicating on that id
// collapses a gap report into a no-gap report, which is the one direction that
// loses evidence nobody else can supply.
func TestAGapChangesTheFindingIdentity(t *testing.T) {
	small := features.Set{
		Deletes: 1, DistinctSizes: 1,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 1, TableSize: 600, SizeKnown: true, Proportion: 0.002},
		},
		Proportion: 0.002, ProportionKnown: true, ProportionCoverage: 1,
	}
	collapse := func(rows int64) []enrich.Delta {
		return []enrich.Delta{{
			Relation: "public.archive", Outcome: enrich.UnexplainedCollapse,
			Before: 1000, After: 1000 - rows, Unexplained: rows, Reason: "no event explains them",
		}}
	}

	none := rules.EvaluateWithEnrichment(small, nil, rules.DefaultConfig()).WithIdentity("db-1")
	gap := rules.EvaluateWithEnrichment(small, collapse(1000), rules.DefaultConfig()).WithIdentity("db-1")

	if none.Verdict != gap.Verdict {
		t.Fatalf("the verdicts differ (%s vs %s); this test only means something when they match",
			none.Verdict, gap.Verdict)
	}
	if none.FindingID == gap.FindingID {
		t.Errorf("a 1,000-row silent collapse did not change the finding id (%s); deduplicating would discard the gap",
			none.FindingID)
	}

	// The SIZE of the gap is part of it too — otherwise a collapse growing
	// between runs looks like the same finding already seen.
	smaller := rules.EvaluateWithEnrichment(small, collapse(10), rules.DefaultConfig()).WithIdentity("db-1")
	if smaller.FindingID == gap.FindingID {
		t.Error("a 10-row and a 1,000-row collapse produced the same finding id")
	}

	// The RELATION is part of it too. Two different tables losing the same number
	// of rows are two different findings, and hashing only the count would merge
	// them.
	other := []enrich.Delta{{
		Relation: "public.ledger", Outcome: enrich.UnexplainedCollapse,
		Before: 1000, After: 0, Unexplained: 1000, Reason: "no event explains them",
	}}
	if elsewhere := rules.EvaluateWithEnrichment(small, other, rules.DefaultConfig()).WithIdentity("db-1"); elsewhere.FindingID == gap.FindingID {
		t.Error("the same collapse on a different relation produced the same finding id")
	}

	// And identity is still stable across replays of the same evidence.
	again := rules.EvaluateWithEnrichment(small, collapse(1000), rules.DefaultConfig()).WithIdentity("db-1")
	if again.FindingID != gap.FindingID {
		t.Errorf("the same evidence produced two ids: %s and %s", again.FindingID, gap.FindingID)
	}
}
