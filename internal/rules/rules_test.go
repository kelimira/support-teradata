package rules_test

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/enrich"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

func destructive() features.Set {
	return features.Set{
		Transactions: 10, Deletes: 500, DistinctSizes: 1, ModalSize: 50, ModalShare: 1,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 500, TableSize: 526, SizeKnown: true, Proportion: 0.95},
		},
		Proportion: 0.95, ProportionKnown: true, ProportionCoverage: 1,
	}
}

// reloaded is `destructive` with the destruction fully explained: every destroyed
// relation was repopulated.
func reloaded() features.Set {
	s := destructive()
	s.UnrefilledRelations = nil
	s.Destroyed = []features.RelationDestruction{
		{Relation: "public.orders", RowsDeleted: 500, TableSize: 526, SizeKnown: true, Proportion: 0.95, Refilled: true},
	}
	return s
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
	if f.RowsDeleted != 500 {
		t.Errorf("rows deleted is %d, expected 500", f.RowsDeleted)
	}
}

// A truncate-and-reload carries no row count for the removed side, so no ratio
// can be formed. RefillAfterTruncate is the only signal, and without it an ETL
// job is indistinguishable from a truncate attack.
func TestAReloadIsSuppressedByEitherShape(t *testing.T) {
	truncated := reloaded()
	truncated.Deletes, truncated.Truncates, truncated.RefillAfterTruncate = 0, 3, true

	if f := rules.Evaluate(truncated, rules.DefaultConfig()); f.Verdict != rules.VerdictSuppressed {
		t.Errorf("truncate-and-reload: verdict is %q, expected suppressed", f.Verdict)
	}

	refilled := reloaded()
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
	attack.Destroyed = []features.RelationDestruction{
		{Relation: "public.orders", Truncated: true, TableSize: 526, SizeKnown: true, Proportion: 1},
	}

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
	unknown.Destroyed = []features.RelationDestruction{{Relation: "public.orders", RowsDeleted: 500}}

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

// counted is DefaultConfig with the denominators vouched for.
//
// A below-threshold all-clear needs a table size somebody stands behind: an
// estimate twice the truth halves every proportion, and a wiped table then
// reports as silence (issue #103). These fixtures set their sizes by hand, so
// vouching is honest here -- and saying it at each site keeps the default
// fail-safe everywhere else.
func counted() rules.Config {
	cfg := rules.DefaultConfig()
	cfg.SizesAreCounts = true
	return cfg
}

// countedAt vouches for the denominators at a caller-chosen threshold.
func countedAt(cfg rules.Config) rules.Config {
	cfg.SizesAreCounts = true
	return cfg
}

func TestASmallDeletionIsBelowThreshold(t *testing.T) {
	small := destructive()
	small.Proportion = 0.10
	small.Destroyed[0].Proportion = 0.10

	f := rules.Evaluate(small, counted())
	if f.Verdict != rules.VerdictBelowThreshold {
		t.Errorf("verdict is %q, expected below_threshold", f.Verdict)
	}
	// The record still exists. The recovery boundary is consumed whether or not
	// detection fires.
	if f.RowsDeleted == 0 || len(f.Relations) == 0 {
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
	s.Destroyed[0].Proportion = 0.5

	if f := rules.Evaluate(s, counted()); f.Verdict != rules.VerdictBelowThreshold {
		t.Fatalf("verdict is %q at the default threshold", f.Verdict)
	}
	if f := rules.Evaluate(s, rules.Config{ProportionThreshold: 0.4, SizesAreCounts: true}); f.Verdict != rules.VerdictFinding {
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
	at.Destroyed[0].Proportion = cfg.ProportionThreshold
	if f := rules.Evaluate(at, cfg); f.Verdict != rules.VerdictFinding {
		t.Errorf("proportion exactly at the threshold reported %q, expected finding", f.Verdict)
	}

	// And the smallest step below it is not.
	just := destructive()
	just.Proportion = cfg.ProportionThreshold - 0.0001
	just.Destroyed[0].Proportion = cfg.ProportionThreshold - 0.0001
	if f := rules.Evaluate(just, countedAt(cfg)); f.Verdict != rules.VerdictBelowThreshold {
		t.Errorf("proportion just below the threshold reported %q, expected below_threshold", f.Verdict)
	}
}

// C1 — A RELOAD OF ONE RELATION MUST NOT VOUCH FOR DESTRUCTION OF ANOTHER.
//
// Measured before the fix: 95,000 rows deleted from `orders` beside a
// truncate-and-reload of a scratch table reported "suppressed, severity none,
// explained by [delete-then-refill]". Cost to an attacker: one INSERT.
func TestAReloadOfOneRelationDoesNotExplainDestructionOfAnother(t *testing.T) {
	decoy := features.Set{
		Deletes: 95000, Truncates: 1, DistinctSizes: 2,
		Relations:           []string{"public.orders", "public.staging_scratch"},
		DestroyedRelations:  []string{"public.orders", "public.staging_scratch"},
		UnrefilledRelations: []string{"public.orders"}, // the scratch table WAS reloaded
		RefillAfterTruncate: true,
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 95000, TableSize: 100000, SizeKnown: true, Proportion: 0.95},
			{Relation: "public.staging_scratch", Truncated: true, TableSize: 10, SizeKnown: true, Proportion: 1, Refilled: true},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(decoy, rules.DefaultConfig())
	if f.Verdict == rules.VerdictSuppressed {
		t.Fatalf("a decoy reload suppressed destruction of another relation: %s", f.Explanation)
	}
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q, expected a finding", f.Verdict)
	}
	// Section 8.2: a partial match LOWERS severity, never removes the finding.
	if f.Severity != rules.SeverityMedium {
		t.Errorf("severity is %q, expected medium for a partially explained destruction", f.Severity)
	}
	if !strings.Contains(f.Explanation, "public.orders") {
		t.Errorf("the explanation does not name the unexplained relation: %q", f.Explanation)
	}
}

// C4 — A DECOY MUST NOT OVERRIDE THE ABSENCE OF THE PRIMARY SIGNAL.
//
// Suppression previously ran ahead of the undecidable branch, so the package's
// headline invariant — an unknown proportion is not a small proportion — was
// bypassed by any reload anywhere.
func TestADecoyReloadDoesNotOverrideAnUnknownProportion(t *testing.T) {
	unsized := features.Set{
		Deletes: 50000, DistinctSizes: 1,
		Relations:           []string{"public.unsized_secrets", "public.scratch"},
		DestroyedRelations:  []string{"public.scratch", "public.unsized_secrets"},
		UnrefilledRelations: []string{"public.unsized_secrets"},
		RefillRatio:         1.0,
		Destroyed: []features.RelationDestruction{
			{Relation: "public.scratch", RowsDeleted: 1, TableSize: 10, SizeKnown: true, Proportion: 0.1, Refilled: true},
			{Relation: "public.unsized_secrets", RowsDeleted: 50000},
		},
		Proportion: 0, ProportionKnown: false, ProportionCoverage: 0,
	}

	f := rules.Evaluate(unsized, rules.DefaultConfig())
	if f.Verdict == rules.VerdictSuppressed {
		t.Fatalf("a decoy reload explained away destruction with no known table size: %s", f.Explanation)
	}
	if f.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdict is %q, expected undecidable", f.Verdict)
	}
}

// C5 — DELETED ROWS AND TRUNCATED RELATIONS ARE NOT THE SAME UNIT.
//
// Summing them produced "4 rows removed" for mal-04, which truncates four
// relations holding 8,580 rows — a 2,145x understatement of the field the
// recovery boundary is consumed from.
func TestTruncatedRelationsAreNotCountedAsRows(t *testing.T) {
	truncs := features.Set{
		Truncates: 4, DistinctSizes: 1,
		Relations:           []string{"a.one", "b.two", "c.three", "d.four"},
		DestroyedRelations:  []string{"a.one", "b.two", "c.three", "d.four"},
		UnrefilledRelations: []string{"a.one", "b.two", "c.three", "d.four"},
		Destroyed: []features.RelationDestruction{
			{Relation: "a.one", Truncated: true, TableSize: 5000, SizeKnown: true, Proportion: 1},
			{Relation: "b.two", Truncated: true, TableSize: 2400, SizeKnown: true, Proportion: 1},
			{Relation: "c.three", Truncated: true, TableSize: 600, SizeKnown: true, Proportion: 1},
			{Relation: "d.four", Truncated: true, TableSize: 580, SizeKnown: true, Proportion: 1},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(truncs, rules.DefaultConfig())
	if f.RowsDeleted != 0 {
		t.Errorf("rows_deleted is %d, but nothing was deleted — only truncated", f.RowsDeleted)
	}
	if f.RelationsTruncated != 4 {
		t.Errorf("relations_truncated is %d, expected 4", f.RelationsTruncated)
	}
	if strings.Contains(f.Explanation, "4 rows") {
		t.Errorf("the explanation reports truncated relations as a row count: %q", f.Explanation)
	}
	if !strings.Contains(f.Explanation, "4 relations truncated") {
		t.Errorf("the explanation does not say what was truncated: %q", f.Explanation)
	}
}

// C6 — A FINDING NAMES WHAT WAS DESTROYED, NOT WHAT WAS TOUCHED.
//
// mal-05 reported four relations, one of which was the attacker's own ransom-note
// table — inserted into, never a victim.
func TestAFindingNamesTheDestroyedRelationsNotEveryRelationTouched(t *testing.T) {
	s := features.Set{
		Deletes: 95000, DistinctSizes: 1,
		Relations:           []string{"public.audit_log", "public.orders", "public.sessions"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 95000, TableSize: 100000, SizeKnown: true, Proportion: 0.95},
		},
		Proportion: 0.95, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, rules.DefaultConfig())
	if len(f.Relations) != 1 || f.Relations[0] != "public.orders" {
		t.Errorf("Relations is %v, expected only the destroyed relation", f.Relations)
	}
	if len(f.RelationsTouched) != 3 {
		t.Errorf("RelationsTouched is %v, expected all three", f.RelationsTouched)
	}
}

// THE THIRD OUTCOME.
//
// mal-16-partition-drop loses rows to dropped partitions and the stream carries
// nothing about
// it: PostgreSQL does not replicate DDL, so a dropped partition emits zero events.
// Without enrichment the rule stage reported "nothing was destroyed in this
// window", which asserts absence. Reporting a finding would claim a visibility we
// do not have. The honest answer is a third thing.
func TestASilentCollapseIsReportedAsAGapNotAsAbsence(t *testing.T) {
	quiet := features.Set{Transactions: 6} // the stream saw nothing destructive
	collapses := []enrich.Delta{{
		Relation: "public.events_2026_q1", Outcome: enrich.UnexplainedCollapse,
		Before: 690400, After: 0, Unexplained: 690400,
	}}

	f := rules.EvaluateWithEnrichment(quiet, collapses, rules.DefaultConfig())

	if f.Verdict == rules.VerdictNoDestruction {
		t.Fatal("690,400 rows vanished and the stage reported that nothing was destroyed")
	}
	if f.Verdict == rules.VerdictFinding {
		t.Fatal("a silent collapse was reported as a detection; the stream saw nothing to detect")
	}
	if f.Verdict != rules.VerdictObservationWithGap {
		t.Errorf("verdict is %q, expected %q", f.Verdict, rules.VerdictObservationWithGap)
	}
	if f.Severity != rules.SeverityNone {
		t.Errorf("severity is %q; a gap is not graded destruction", f.Severity)
	}
	if len(f.Relations) != 1 || f.Relations[0] != "public.events_2026_q1" {
		t.Errorf("relations is %v, expected the collapsed relation", f.Relations)
	}
	for _, want := range []string{"690400", "no event to explain", "does not replicate DDL"} {
		if !strings.Contains(f.Explanation, want) {
			t.Errorf("the explanation never says %q: %q", want, f.Explanation)
		}
	}
}

// A genuinely quiet window must still say so. Without this, the test above passes
// on an implementation that calls everything a gap.
func TestAQuietWindowWithNoCollapseIsStillNoDestruction(t *testing.T) {
	quiet := features.Set{Transactions: 6, Inserts: 40}
	if f := rules.EvaluateWithEnrichment(quiet, nil, rules.DefaultConfig()); f.Verdict != rules.VerdictNoDestruction {
		t.Errorf("verdict is %q, expected no_destruction", f.Verdict)
	}
}

// A window that carries destruction is judged on that destruction. A collapse
// alongside observed deletions must not downgrade a real finding into a gap.
func TestObservedDestructionIsNotDowngradedByACollapse(t *testing.T) {
	collapses := []enrich.Delta{{
		Relation: "public.other", Outcome: enrich.UnexplainedCollapse, Unexplained: 1000,
	}}
	f := rules.EvaluateWithEnrichment(destructive(), collapses, rules.DefaultConfig())
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("verdict is %q; observed destruction must still be graded on itself", f.Verdict)
	}
}

// features.Set.Truncates counts truncate OPERATIONS. A reload that truncates one
// table six times has Truncates == 6, and reporting "6 relations truncated" is
// the same wrong-units error as summing truncates with rows, one level down.
// Measured on ben-11 before the fix: "6 relation(s) truncated across 1 relation(s)".
func TestTruncateOperationsAreNotCountedAsRelations(t *testing.T) {
	repeated := features.Set{
		Truncates: 6, DistinctSizes: 1,
		Relations:          []string{"analytics.dim_product"},
		DestroyedRelations: []string{"analytics.dim_product"},
		Destroyed: []features.RelationDestruction{
			{Relation: "analytics.dim_product", Truncated: true, TableSize: 840, SizeKnown: true, Proportion: 1},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(repeated, rules.DefaultConfig())
	if f.RelationsTruncated != 1 {
		t.Errorf("relations_truncated is %d for six truncates of one relation, expected 1", f.RelationsTruncated)
	}
	if strings.Contains(f.Explanation, "6 relation") {
		t.Errorf("the explanation reports truncate operations as relations: %q", f.Explanation)
	}
}

// THE VERDICT IS JUDGED ON WHAT NOTHING ACCOUNTED FOR.
//
// Measured on real captured traffic: a test-data reseed running alongside
// ordinary session expiry reported "up to 100.0% of a single relation" at
// severity HIGH. The 100% was the reseed — fully refilled and correctly
// explained — while the only unexplained destruction was 180 expired sessions,
// 2.3% of their table. Three of twenty benign real-traffic runs fired this way,
// all in windows containing a job plus ordinary traffic, which is every window a
// production database produces.
func TestTheVerdictIgnoresDestructionADiscriminatorExplained(t *testing.T) {
	s := features.Set{
		Deletes: 6180, DistinctSizes: 2,
		Relations:           []string{"qw.cart_items", "qw.sessions"},
		DestroyedRelations:  []string{"qw.cart_items", "qw.sessions"},
		UnrefilledRelations: []string{"qw.sessions"}, // the reseed WAS refilled
		Destroyed: []features.RelationDestruction{
			{Relation: "qw.cart_items", RowsDeleted: 6000, TableSize: 6000, SizeKnown: true, Proportion: 1.0, Refilled: true},
			{Relation: "qw.sessions", RowsDeleted: 180, TableSize: 8000, SizeKnown: true, Proportion: 0.023},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, counted())
	if f.Verdict == rules.VerdictFinding {
		t.Fatalf("a reload took its severity from the relation it had just explained: %s", f.Explanation)
	}
	if f.Verdict != rules.VerdictBelowThreshold {
		t.Errorf("verdict is %q, expected below_threshold", f.Verdict)
	}
	if !strings.Contains(f.Explanation, "2.3%") {
		t.Errorf("the explanation does not report the UNEXPLAINED share: %q", f.Explanation)
	}
	if strings.Contains(f.Explanation, "100.0%") {
		t.Errorf("the explanation reports the explained relation's share: %q", f.Explanation)
	}
}

// And the converse, which is what stops this being a hole: real destruction
// sharing a window with a legitimate reload must still fire. If it did not, an
// attacker would only need to trigger an ETL job to go quiet.
func TestARealDeletionBesideALegitimateReloadStillFires(t *testing.T) {
	s := features.Set{
		Deletes: 6950, DistinctSizes: 2,
		Relations:           []string{"qw.cart_items", "public.orders"},
		DestroyedRelations:  []string{"public.orders", "qw.cart_items"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 950, TableSize: 1000, SizeKnown: true, Proportion: 0.95},
			{Relation: "qw.cart_items", RowsDeleted: 6000, TableSize: 6000, SizeKnown: true, Proportion: 1.0, Refilled: true},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, rules.DefaultConfig())
	if f.Verdict != rules.VerdictFinding {
		t.Fatalf("verdict is %q; destruction beside a reload must still be reported: %s", f.Verdict, f.Explanation)
	}
	if !strings.Contains(f.Explanation, "95.0%") {
		t.Errorf("the explanation does not report the unexplained relation's share: %q", f.Explanation)
	}
}

// An unexplained relation with no known size is undecidable, not small — the same
// invariant one level down. Without this, an attacker destroying an unsized table
// beside an explained reload would read as below threshold.
func TestAnUnsizedUnexplainedRelationIsUndecidable(t *testing.T) {
	s := features.Set{
		Deletes: 50000, DistinctSizes: 2,
		Relations:           []string{"public.secrets", "qw.cart_items"},
		DestroyedRelations:  []string{"public.secrets", "qw.cart_items"},
		UnrefilledRelations: []string{"public.secrets"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.secrets", RowsDeleted: 50000, SizeKnown: false},
			{Relation: "qw.cart_items", RowsDeleted: 6000, TableSize: 6000, SizeKnown: true, Proportion: 1.0, Refilled: true},
		},
		Proportion: 1.0, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, rules.DefaultConfig())
	if f.Verdict == rules.VerdictBelowThreshold {
		t.Fatalf("destruction of an unsized relation read as small: %s", f.Explanation)
	}
	if f.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdict is %q, expected undecidable", f.Verdict)
	}
}

// A finding must always serialise. This does NOT pin the empty-set guard in
// unexplainedProportion — removing that guard is an equivalent mutation, checked
// and confirmed — but a NaN anywhere in a finding makes it unserialisable, and a
// finding that cannot be emitted is worse than one that is wrong. Cheap to hold.
func TestAFullyExplainedWindowReportsNumbersAndNotNaN(t *testing.T) {
	// Truncate with no refill, and nothing recorded as unrefilled — reachable,
	// and the only shape that reaches the threshold check with nothing
	// unexplained.
	s := features.Set{
		Truncates: 1, DistinctSizes: 1,
		DestroyedRelations: []string{"a.b"},
		ProportionKnown:    true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, rules.DefaultConfig())
	if math.IsNaN(f.ProportionCoverage) {
		t.Error("proportion coverage is NaN")
	}
	for _, bad := range []string{"NaN", "+Inf", "-Inf"} {
		if strings.Contains(f.Explanation, bad) {
			t.Errorf("the explanation contains %s: %q", bad, f.Explanation)
		}
	}
	b, err := json.Marshal(f)
	if err != nil {
		// encoding/json refuses NaN outright, so this is the sharpest possible
		// check: a NaN anywhere in the finding makes it unserialisable, and a
		// finding that cannot be emitted is worse than a wrong one.
		t.Fatalf("the finding will not serialise: %v", err)
	}
	if strings.Contains(string(b), "NaN") {
		t.Errorf("NaN reached the JSON output: %s", b)
	}
}

// A GAP MUST SURVIVE A WINDOW THAT ALSO DESTROYED SOMETHING VISIBLY.
//
// Gaps used to be consulted only when the window carried no destruction at all,
// which made the feature unreachable in production: a window with zero deletes
// and zero truncates is essentially never what a real database produces.
// Measured — appending ONE ordinary one-row delete to the partition-drop
// scenario made a 6,904-row silent collapse disappear from the report entirely,
// and the output then asserted "at most 0.2% of any one relation left
// unaccounted for" while 36.3% of a relation was unaccounted for.
func TestAGapSurvivesAWindowThatAlsoDestroyedSomething(t *testing.T) {
	visible := features.Set{
		Deletes: 1, DistinctSizes: 1,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 1, TableSize: 600, SizeKnown: true, Proportion: 0.002},
		},
		Proportion: 0.002, ProportionKnown: true, ProportionCoverage: 1,
	}
	collapses := []enrich.Delta{{
		Relation: "public.orders_archive", Outcome: enrich.UnexplainedCollapse,
		Before: 19000, After: 12096, Unexplained: 6904, Reason: "no event explains them",
	}}

	f := rules.EvaluateWithEnrichment(visible, collapses, rules.DefaultConfig())

	if len(f.Gaps) != 1 {
		t.Fatalf("the gap was discarded because the window also destroyed something: %+v", f.Gaps)
	}
	if f.Gaps[0].Unexplained != 6904 {
		t.Errorf("gap reports %d rows, expected 6904", f.Gaps[0].Unexplained)
	}
	// The percentage must not be presented as a bound on what happened.
	if !strings.Contains(f.Explanation, "SEPARATELY") {
		t.Errorf("the explanation does not mention the gap: %q", f.Explanation)
	}
	if !strings.Contains(f.Explanation, "observed relation") {
		t.Errorf("the explanation claims a bound it cannot support: %q", f.Explanation)
	}
	if !strings.Contains(rules.Report(f), "public.orders_archive") {
		t.Error("the report does not name the relation that lost rows silently")
	}
}

// The parameter is typed []enrich.Delta and named for collapses, but nothing in
// the type enforces it. A caller handing over the whole Compare result would
// otherwise turn every quiet window into a gap of "0 row(s)".
func TestNonCollapseDeltasAreNotReportedAsGaps(t *testing.T) {
	quiet := features.Set{Transactions: 3, Inserts: 10}
	everything := []enrich.Delta{
		{Relation: "a.grew", Outcome: enrich.Grew},
		{Relation: "b.fine", Outcome: enrich.Accounted},
		{Relation: "c.unknown", Outcome: enrich.Unknown},
	}

	f := rules.EvaluateWithEnrichment(quiet, everything, rules.DefaultConfig())
	if len(f.Gaps) != 0 {
		t.Errorf("non-collapse outcomes were reported as gaps: %+v", f.Gaps)
	}
	if f.Verdict != rules.VerdictNoDestruction {
		t.Errorf("verdict is %q; a window with no collapses and no destruction is quiet", f.Verdict)
	}
}

// THE VERDICT IS JUDGED ON WHAT THE WINDOW TOOK FROM THE TABLE, not on how many
// rows it deleted.
//
// A job that inserts rows and then deletes them has destroyed nothing stored.
// Counting those deletions against the table is how a test-data reseed reads as
// a wipe -- and it is the same error as counting unrelated inserts as a reload,
// one measure to the left (#65, #131).
//
// Without the subtraction this window is 60% and reportable; with it, 10% and
// silent. Nothing else about the two cases differs.
func TestChurnedRowsAreNotJudgedAsDestruction(t *testing.T) {
	// 600 deletions, of which 500 removed rows this same window inserted.
	s := features.Set{
		Transactions: 12, Deletes: 600, Inserts: 500,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{{
			Relation: "public.orders", RowsDeleted: 600, RowsChurned: 500,
			TableSize: 1000, SizeKnown: true, Proportion: 0.6,
		}},
		Proportion: 0.6, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, counted())
	if f.Verdict == rules.VerdictFinding {
		t.Errorf("a window that deleted 500 rows it had just inserted was reported as "+
			"destroying 60%% of the table: %s", f.Explanation)
	}

	// The same window without the churn IS reportable, which is what makes the
	// assertion above about churn rather than about the threshold.
	bare := s
	bare.Destroyed = []features.RelationDestruction{{
		Relation: "public.orders", RowsDeleted: 600, TableSize: 1000, SizeKnown: true, Proportion: 0.6,
	}}
	if g := rules.Evaluate(bare, counted()); g.Verdict != rules.VerdictFinding {
		t.Errorf("600 stored rows of 1000 is 60%% and must be reported; got %q. "+
			"Without this the test above passes for the wrong reason", g.Verdict)
	}
}

// TestChurnDoesNotExcuseWhatItDidNotCreate. Subtraction, not suppression: the
// rows a window did not create are still counted, so a wipe cannot hide behind
// a little churn beside it.
func TestChurnDoesNotExcuseWhatItDidNotCreate(t *testing.T) {
	s := features.Set{
		Transactions: 12, Deletes: 1000, Inserts: 50,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{{
			// 950 of the 1000 deleted rows pre-existed this window.
			Relation: "public.orders", RowsDeleted: 1000, RowsChurned: 50,
			TableSize: 1000, SizeKnown: true, Proportion: 1,
		}},
		Proportion: 1, ProportionKnown: true, ProportionCoverage: 1,
	}

	f := rules.Evaluate(s, counted())
	if f.Verdict != rules.VerdictFinding {
		t.Errorf("a window that destroyed 950 stored rows of 1000 was not reported: %q — %s",
			f.Verdict, f.Explanation)
	}
	if f.Severity != rules.SeverityHigh {
		t.Errorf("severity is %q, want high: 95%% of a relation is gone", f.Severity)
	}
}

// TestChurnChangesTheFindingID.
//
// Churn is subtracted from the destruction a verdict is judged on, so two
// findings with identical relations, deletions and sizes can report different
// shares and print different sentences. If the id does not cover it, a consumer
// deduplicating on finding_id collapses the un-excused report into the excused
// one — the same collision the gaps note records, one field later.
func TestChurnChangesTheFindingID(t *testing.T) {
	base := features.Set{
		Transactions: 7, Deletes: 700,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Proportion:          0.7, ProportionKnown: true, ProportionCoverage: 1,
	}
	plain, churned := base, base
	plain.Destroyed = []features.RelationDestruction{{
		Relation: "public.orders", RowsDeleted: 700, TableSize: 1000, SizeKnown: true, Proportion: 0.7,
	}}
	churned.Destroyed = []features.RelationDestruction{{
		Relation: "public.orders", RowsDeleted: 700, RowsChurned: 100,
		TableSize: 1000, SizeKnown: true, Proportion: 0.7,
	}}

	a := rules.Evaluate(plain, counted()).WithIdentity("s")
	b := rules.Evaluate(churned, counted()).WithIdentity("s")

	if a.Explanation == b.Explanation {
		t.Fatalf("the two findings say the same thing, so this test cannot show a "+
			"collision: %q", a.Explanation)
	}
	if a.FindingID == b.FindingID {
		t.Errorf("two findings that say different things share one id %s:\n  %s\n  %s",
			a.FindingID, a.Explanation, b.Explanation)
	}
}

// The sentence the design argues for as "attributes, not vetoes" had no test at
// all: churn could stop being mentioned and nothing would notice.
//
// A count with no context invites the wrong conclusion in both directions. "912
// rows deleted" reads as a wipe when most of them were inserted moments earlier
// by the job doing the deleting — and mentioning churn on three rows out of
// nine hundred is noise in a sentence people read quickly.
func TestTheFindingSaysWhenDestructionWasItsOwnData(t *testing.T) {
	with := func(deleted, churned int) rules.Finding {
		s := features.Set{
			Transactions: 5, Deletes: deleted,
			Relations:           []string{"public.orders"},
			DestroyedRelations:  []string{"public.orders"},
			UnrefilledRelations: []string{"public.orders"},
			Destroyed: []features.RelationDestruction{{
				Relation: "public.orders", RowsDeleted: deleted, RowsChurned: churned,
				TableSize: 1000, SizeKnown: true,
				Proportion: float64(deleted) / 1000,
			}},
			Proportion: float64(deleted) / 1000, ProportionKnown: true, ProportionCoverage: 1,
		}
		return rules.Evaluate(s, counted())
	}

	// A real share of the whole: say so.
	loud := with(900, 700)
	if !strings.Contains(loud.Explanation, "700 of them rows this window had itself inserted") {
		t.Errorf("a window that deleted 700 rows it had just inserted did not say so:\n  %s",
			loud.Explanation)
	}

	// A trace of it: do not clutter the sentence.
	quiet := with(900, 3)
	if strings.Contains(quiet.Explanation, "had itself inserted") {
		t.Errorf("three churned rows out of nine hundred were mentioned; that is noise "+
			"in a sentence people read quickly:\n  %s", quiet.Explanation)
	}

	// None at all: nothing to say.
	none := with(900, 0)
	if strings.Contains(none.Explanation, "had itself inserted") {
		t.Errorf("churn was mentioned where there was none:\n  %s", none.Explanation)
	}
}

// The window rule is context, not evidence. The same window read from the
// ledger file and from the bus is one finding with one id, whichever rule
// closed it -- demo-validate compares the two paths by id, and this is why
// that comparison still holds.
func TestTheWindowRuleIsNotPartOfTheIdentity(t *testing.T) {
	s := features.Set{
		Transactions: 1, Deletes: 500,
		Relations: []string{"public.orders"}, DestroyedRelations: []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed: []features.RelationDestruction{
			{Relation: "public.orders", RowsDeleted: 500, TableSize: 526, SizeKnown: true, Proportion: 0.95},
		},
	}
	a := rules.Evaluate(s, rules.DefaultConfig()).WithIdentity("db")
	b := a
	b.WindowClosedBy = "idle 2s"
	b = b.WithIdentity("db")
	if a.FindingID == "" || a.FindingID != b.FindingID {
		t.Errorf("the window rule changed the identity: %q vs %q", a.FindingID, b.FindingID)
	}
}

// Coverage is evidence about the record itself, so it is part of the identity:
// which slot, why, when it was observed, and from what position. Without it
// every gap on a source hashed to one id.
func TestCoverageIsPartOfTheIdentity(t *testing.T) {
	base := rules.Finding{Detector: rules.DetectorCoverageGap, Verdict: rules.VerdictUndecidable,
		Coverage: &rules.Coverage{Slot: "s", Lineage: "1", Reason: "lost", ObservedAt: "2026-09-02T10:00:00Z", LastAccepted: "0/200", ServerConfirmed: "0/100"}}
	a := base.WithIdentity("db")
	for name, mutate := range map[string]func(*rules.Coverage){
		"slot":     func(c *rules.Coverage) { c.Slot = "t" },
		"lineage":  func(c *rules.Coverage) { c.Lineage = "2" },
		"reason":   func(c *rules.Coverage) { c.Reason = "missing" },
		"time":     func(c *rules.Coverage) { c.ObservedAt = "2026-09-02T11:00:00Z" },
		"boundary": func(c *rules.Coverage) { c.LastAccepted = "0/300" },
		"server":   func(c *rules.Coverage) { c.ServerConfirmed = "0/150" },
	} {
		c := *base.Coverage
		mutate(&c)
		b := base
		b.Coverage = &c
		if b.WithIdentity("db").FindingID == a.FindingID {
			t.Errorf("changing the coverage %s did not change the identity", name)
		}
	}
	if base.WithIdentity("db").FindingID != a.FindingID {
		t.Error("the same coverage produced two ids")
	}
}
