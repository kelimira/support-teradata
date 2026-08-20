package rules_test

import (
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/features"
	"github.com/kelimira/quell/internal/rules"
)

func destructive() features.Set {
	return features.Set{
		Transactions: 10, Deletes: 500, DistinctSizes: 1, ModalSize: 50, ModalShare: 1,
		Relations: []string{"public.orders"}, Proportion: 0.95, ProportionKnown: true, ProportionCoverage: 1,
	}
}

func check(t *testing.T, f rules.Finding, name string) rules.Check {
	t.Helper()
	for _, c := range f.Checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("%s was never considered; a discriminator that does not appear cannot be audited", name)
	return rules.Check{}
}

func TestALargeUnexplainedDeletionIsAFinding(t *testing.T) {
	f := rules.Evaluate(destructive(), rules.DefaultConfig())
	if f.Verdict != rules.VerdictFinding {
		t.Fatalf("verdict is %q, expected finding: %s", f.Verdict, f.Explanation)
	}
	if f.Severity != rules.SeverityHigh {
		t.Errorf("severity is %q", f.Severity)
	}
	if f.RowsDestroyed != 500 {
		t.Errorf("rows destroyed is %d, expected 500", f.RowsDestroyed)
	}
}

// A truncate-and-reload carries no row count for the removed side, so no ratio
// can be formed. RefillAfterTruncate is the only signal, and without it an ETL
// job is indistinguishable from a truncate attack.
func TestAReloadIsSuppressedByEitherShape(t *testing.T) {
	truncated := destructive()
	truncated.Deletes, truncated.Truncates, truncated.RefillAfterTruncate = 0, 3, true

	if f := rules.Evaluate(truncated, rules.DefaultConfig()); f.Verdict != rules.VerdictSuppressed {
		t.Errorf("truncate-and-reload: verdict is %q, expected suppressed", f.Verdict)
	}

	refilled := destructive()
	refilled.RefillRatio = 1.0
	f := rules.Evaluate(refilled, rules.DefaultConfig())
	if f.Verdict != rules.VerdictSuppressed {
		t.Errorf("delete-and-reload: verdict is %q, expected suppressed", f.Verdict)
	}
	if got := f.SuppressedBy(); len(got) != 1 || got[0] != "delete-then-refill" {
		t.Errorf("suppressed by %v", got)
	}
}

// A truncate attack looks exactly like an ETL reload minus the refill. If this
// stops holding, the discriminator has stopped discriminating.
func TestATruncateWithoutRefillIsNotSuppressed(t *testing.T) {
	attack := destructive()
	attack.Deletes, attack.Truncates, attack.RefillAfterTruncate = 0, 3, false

	f := rules.Evaluate(attack, rules.DefaultConfig())
	if f.Verdict == rules.VerdictSuppressed {
		t.Fatalf("a truncate with no refill was suppressed: %s", f.Explanation)
	}
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q, expected finding", f.Verdict)
	}
}

// THE DISTINCTION THIS PACKAGE EXISTS TO PRESERVE.
//
// An unknown proportion is not a small proportion. Collapsing them would let a
// missing table size read as a deletion too small to report — and proportion is
// exactly the feature a stream cannot supply on its own, so this is the common
// case in production rather than an edge.
func TestAnUnknownProportionIsNotASmallOne(t *testing.T) {
	unknown := destructive()
	unknown.Proportion, unknown.ProportionKnown, unknown.ProportionCoverage = 0, false, 0

	f := rules.Evaluate(unknown, rules.DefaultConfig())
	if f.Verdict == rules.VerdictBelowThreshold {
		t.Fatal("a deletion with no known table size was reported as below threshold")
	}
	if f.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdict is %q, expected undecidable", f.Verdict)
	}
	if !strings.Contains(f.Explanation, "no known size") {
		t.Errorf("the explanation does not say why: %q", f.Explanation)
	}
}

func TestASmallDeletionIsBelowThreshold(t *testing.T) {
	small := destructive()
	small.Proportion = 0.10

	f := rules.Evaluate(small, rules.DefaultConfig())
	if f.Verdict != rules.VerdictBelowThreshold {
		t.Errorf("verdict is %q, expected below_threshold", f.Verdict)
	}
	// The record still exists. The recovery boundary is consumed whether or not
	// detection fires.
	if f.RowsDestroyed == 0 || len(f.Relations) == 0 {
		t.Error("a below-threshold verdict dropped the evidence it observed")
	}
}

func TestNoDestructionIsNotAFinding(t *testing.T) {
	quiet := features.Set{Transactions: 5, Inserts: 100, Updates: 20}
	if f := rules.Evaluate(quiet, rules.DefaultConfig()); f.Verdict != rules.VerdictNoDestruction {
		t.Errorf("verdict is %q, expected no_destruction", f.Verdict)
	}
}

// Every discriminator records its outcome even when it does not suppress. A
// discriminator that only appears when it fires makes a missing finding
// indistinguishable from a finding that was never generated.
func TestDiscriminatorsRecordThemselvesWhenTheyDoNotFire(t *testing.T) {
	f := rules.Evaluate(destructive(), rules.DefaultConfig())
	if len(f.Checks) == 0 {
		t.Fatal("a finding carried no record of what was checked")
	}
	c := check(t, f, "delete-then-refill")
	if c.Suppresses {
		t.Error("the refill check suppressed a finding it should not have")
	}
	if c.Detail == "" {
		t.Error("a check that ran recorded no detail, so a reader cannot audit it")
	}
}

// Quantisation is recorded but MUST NOT suppress. It describes a job, and nothing
// identifies a job within a stream: measured (#47), the same batched purge reports
// modal_share 1.000 alone and 0.476 with ordinary deletes beside it. Suppressing
// on it would suppress on whatever traffic dominated the window.
func TestQuantisationNeverSuppresses(t *testing.T) {
	perfectlyBatched := destructive()
	perfectlyBatched.ModalShare, perfectlyBatched.ModalSize, perfectlyBatched.DistinctSizes = 1.0, 100, 1

	f := rules.Evaluate(perfectlyBatched, rules.DefaultConfig())
	c := check(t, f, "batch-quantisation")
	if c.Suppresses {
		t.Fatal("batch quantisation suppressed a finding; it describes a window, not a job (#47)")
	}
	if c.Applied {
		t.Error("batch quantisation reported itself as applied while it is only recorded")
	}
	if c.Reason == "" {
		t.Error("a check that did not apply must say why")
	}
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q; perfect batching must not change it", f.Verdict)
	}
}

// The threshold is fitted to the corpus, so it must be a knob rather than a
// constant — re-fitting it against a design partner's traffic is expected.
func TestTheThresholdIsConfigurable(t *testing.T) {
	s := destructive()
	s.Proportion = 0.5

	if f := rules.Evaluate(s, rules.DefaultConfig()); f.Verdict != rules.VerdictBelowThreshold {
		t.Fatalf("verdict is %q at the default threshold", f.Verdict)
	}
	if f := rules.Evaluate(s, rules.Config{ProportionThreshold: 0.4}); f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q at a 0.4 threshold, expected finding", f.Verdict)
	}
}

// A proportion exactly at the threshold is a finding: "a 60% reporting
// threshold" means at or above. The boundary needs pinning because the threshold
// is a knob, and an off-by-one here silently changes what a re-fitted threshold
// means for every deployment that sets it.
func TestAProportionExactlyAtTheThresholdIsAFinding(t *testing.T) {
	cfg := rules.DefaultConfig()

	at := destructive()
	at.Proportion = cfg.ProportionThreshold
	if f := rules.Evaluate(at, cfg); f.Verdict != rules.VerdictFinding {
		t.Errorf("proportion exactly at the threshold reported %q, expected finding", f.Verdict)
	}

	// And the smallest step below it is not.
	just := destructive()
	just.Proportion = cfg.ProportionThreshold - 0.0001
	if f := rules.Evaluate(just, cfg); f.Verdict != rules.VerdictBelowThreshold {
		t.Errorf("proportion just below the threshold reported %q, expected below_threshold", f.Verdict)
	}
}
