package rules_test

import (
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/features"
	"github.com/kelimira/quell/internal/rules"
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
