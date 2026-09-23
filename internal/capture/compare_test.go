package capture_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/capture"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

// A corpus in which every feature is admissible, so that admissibility of the
// CAPTURE is what each test isolates.
func authored() map[string]features.Set {
	base := features.Set{
		KeyShapeKnown: true, KeyShapeCoverage: 1, ProportionKnown: true, ProportionCoverage: 1,
		Deletes: 10, DistinctSizes: 1,
	}
	a, b, mid := base, base, base
	a.DestructiveShare, a.ModalShare, a.RefillRatio, a.PrefixExtent, a.Proportion = 0.1, 0.9, 0.0, 0.2, 0.05
	b.DestructiveShare, b.ModalShare, b.RefillRatio, b.PrefixExtent, b.Proportion = 0.5, 1.0, 1.0, 0.6, 0.30
	// A THIRD scenario, strictly between the other two on every feature.
	//
	// This is not padding. With only two scenarios, min/max is trivially
	// correct under almost any mutation of the accumulation logic: mutating
	// `v > r.Max` to `v > r.Min` in Ranges() survived the entire suite until
	// this scenario existed, and produced four wrong maxima on the real corpus.
	mid.DestructiveShare, mid.ModalShare, mid.RefillRatio, mid.PrefixExtent, mid.Proportion = 0.3, 0.95, 0.5, 0.4, 0.15
	return map[string]features.Set{"a": a, "b": b, "mid": mid}
}

func admissibleCapture() features.Set {
	return features.Set{
		KeyShapeKnown: true, KeyShapeCoverage: 1, ProportionKnown: true, ProportionCoverage: 1,
		Deletes: 10, DistinctSizes: 1,
	}
}

// deletedRelation builds the per-relation record a capture would carry, so a
// test can withhold key shape for the reason it means to withhold it for. The
// withheld REASON is derived from these, and reporting the wrong cause is the
// defect this file exists for.
func deletedRelation(rel string, numeric, observed bool) features.RelationDestruction {
	return features.RelationDestruction{
		Relation: rel, RowsDeleted: 10,
		KeysNumeric: numeric, ExtentObserved: observed,
		KeyShapeKnown: numeric && observed,
	}
}

func find(t *testing.T, vs []capture.Verdict, name string) capture.Verdict {
	t.Helper()
	for _, v := range vs {
		if v.Feature == name {
			return v
		}
	}
	t.Fatalf("%s was not compared at all", name)
	return capture.Verdict{}
}

// The question is not whether captured traffic differs from the fixtures — it
// will, and that means nothing. It is whether it reaches values they never do.
func TestAValueInsideTheCorpusRangeIsNotAFinding(t *testing.T) {
	c := admissibleCapture()
	c.DestructiveShare, c.ModalShare, c.RefillRatio = 0.3, 0.95, 0.5
	c.PrefixExtent, c.Proportion = 0.4, 0.1
	for _, v := range capture.Compare(c, authored()) {
		if v.Status == capture.Outside {
			t.Errorf("%s reported outside at %v, corpus covers %v..%v", v.Feature, v.Captured, v.Min, v.Max)
		}
	}
}

func TestAValueBeyondTheCorpusRangeIsAFinding(t *testing.T) {
	c := admissibleCapture()
	c.DestructiveShare = 0.9
	c.ModalShare, c.RefillRatio, c.PrefixExtent, c.Proportion = 0.95, 0.5, 0.4, 0.1

	verdicts := capture.Compare(c, authored())
	v := find(t, verdicts, "destructive_share")
	if v.Status != capture.Outside {
		t.Errorf("0.9 against a corpus reaching 0.5 was reported %q", v.Status)
	}
	// 0.4 beyond a range of width 0.4 is exactly one range-width out.
	if v.Distance != 1 {
		t.Errorf("distance is %v, expected 1", v.Distance)
	}
	if verdicts[0].Status != capture.Outside {
		t.Errorf("an outside feature must sort first, got %s/%s", verdicts[0].Feature, verdicts[0].Status)
	}
}

// THE DEFECT THIS FILE EXISTS FOR.
//
// prefix_extent is zero both when deletions are packed at the head of a key
// range and when no key was recoverable. Scoring the second case would report a
// confident finding about real traffic that is really a statement about our
// parser.
//
// The example this comment used to carry is gone: a key named `event_id` was
// unreadable by the capture instrument, so identical traffic scored 0 with the
// extent unobserved against 0.6 with it observed. The key is now inferred from
// the relation's own deletes and the column's name is irrelevant.
//
// The rule this test protects is unchanged and still needed, because the
// remaining case is real: a relation never deleted from has no observable key,
// and a feature computed from a key that was never seen must not be scored.
func TestAFeatureTheCaptureCouldNotComputeIsNeverScored(t *testing.T) {
	blind := admissibleCapture()
	// The only relation that lost rows was never seen another way.
	blind.KeyShapeKnown, blind.KeyShapeCoverage = false, 0
	blind.Destroyed = []features.RelationDestruction{deletedRelation("public.orders", true, false)}

	v := find(t, capture.Compare(blind, authored()), "prefix_extent")
	if v.Status == capture.Outside || v.Status == capture.Within {
		t.Fatalf("prefix_extent was scored %q from a capture that could not compute it", v.Status)
	}
	if v.Status != capture.NotComputable {
		t.Errorf("status is %q, expected %q", v.Status, capture.NotComputable)
	}
	if v.Reason == "" {
		t.Error("a feature reported as not computable must say why")
	}
	if !strings.Contains(v.Reason, "deletion artefact") {
		t.Errorf("the reason does not name the cause that held: %q", v.Reason)
	}

	nonNumeric := admissibleCapture()
	nonNumeric.KeyShapeKnown, nonNumeric.KeyShapeCoverage = false, 0
	nonNumeric.Destroyed = []features.RelationDestruction{deletedRelation("qw.sessions", false, true)}
	got := find(t, capture.Compare(nonNumeric, authored()), "key_density")
	if got.Status != capture.NotComputable {
		t.Errorf("key_density from non-numeric keys was scored %q", got.Status)
	}
	// The two causes are different and must not be reported as one another: an
	// unordered key is a permanent property of the schema, an unobserved key
	// range is a property of what else the window contained.
	if !strings.Contains(got.Reason, "single numeric keys") {
		t.Errorf("the reason does not name the cause that held: %q", got.Reason)
	}
}

// #54. One UUID-keyed relation beside numeric ones must not withhold key shape
// for the whole capture — that condition is the DEFAULT on a real database, and
// under it both features were unavailable in every one of the twenty stream
// captures §8.2.2 reports.
func TestOneUnorderedRelationDoesNotWithholdKeyShapeForTheCapture(t *testing.T) {
	mixed := admissibleCapture()
	mixed.PrefixExtent, mixed.KeyDensity = 0.4, 0.5
	mixed.KeyShapeKnown, mixed.KeyShapeCoverage = false, 0.5
	mixed.Destroyed = []features.RelationDestruction{
		deletedRelation("qw.events", true, true),    // bigserial
		deletedRelation("qw.sessions", false, true), // uuid
	}

	for _, name := range []string{"prefix_extent", "key_density"} {
		v := find(t, capture.Compare(mixed, authored()), name)
		if v.Status == capture.NotComputable {
			t.Errorf("%s was withheld from a capture that measured one of two relations: %q", name, v.Reason)
		}
	}
}

// The same rule on the other side: a proportion computed over half the
// relations is a statement about half the relations.
func TestAnUnknownDenominatorMakesProportionNotComputable(t *testing.T) {
	c := admissibleCapture()
	c.ProportionKnown, c.ProportionCoverage, c.Proportion = false, 0.5, 0.9

	v := find(t, capture.Compare(c, authored()), "proportion")
	if v.Status != capture.NotComputable {
		t.Errorf("proportion was scored %q with only half the denominators known", v.Status)
	}
	if !strings.Contains(v.Reason, "50%") {
		t.Errorf("the reason does not carry the coverage: %q", v.Reason)
	}
}

// A corpus that cannot compute a feature has not covered it, and a captured
// value must not be scored against a range built from nothing.
func TestACorpusWithNoAdmissibleValueYieldsNoRange(t *testing.T) {
	blindCorpus := map[string]features.Set{
		"a": {PrefixExtent: 0.2, Deletes: 1, DistinctSizes: 1},
		"b": {PrefixExtent: 0.6, Deletes: 1, DistinctSizes: 1},
	}
	v := find(t, capture.Compare(admissibleCapture(), blindCorpus), "prefix_extent")
	if v.Status != capture.NotCovered {
		t.Errorf("status is %q, expected %q", v.Status, capture.NotCovered)
	}
	if r := capture.Ranges(blindCorpus)["prefix_extent"]; r.Scenarios != 0 || r.Inadmissible != 2 {
		t.Errorf("range reports %d scenarios / %d inadmissible, expected 0/2", r.Scenarios, r.Inadmissible)
	}
}

// A range built from one scenario must not be mistaken for one built from twenty.
func TestRangeCarriesItsDenominator(t *testing.T) {
	r := capture.Ranges(authored())["destructive_share"]
	if r.Scenarios != 3 {
		t.Errorf("scenarios is %d, expected 3", r.Scenarios)
	}
	if r.Min != 0.1 || r.Max != 0.5 {
		t.Errorf("range is %v..%v, expected 0.1..0.5", r.Min, r.Max)
	}
}

// Slightly outside and an order of magnitude outside are different findings.
func TestDistanceSeparatesASmallMissFromALargeOne(t *testing.T) {
	at := func(x float64) float64 {
		c := admissibleCapture()
		c.DestructiveShare = x
		return find(t, capture.Compare(c, authored()), "destructive_share").Distance
	}
	if at(0.54) >= at(4.5) {
		t.Errorf("a small miss (%v) did not rank below a large one (%v)", at(0.54), at(4.5))
	}
}

// A corpus in which every admissible scenario produced the same value has a
// point, not a range. Landing on it is not agreement with a range, and landing
// off it cannot honestly be expressed as a multiple of a width that is zero.
func TestASinglePointCorpusIsNotARange(t *testing.T) {
	single := map[string]features.Set{
		"a": {DestructiveShare: 0.2, Deletes: 1, DistinctSizes: 1},
		"b": {DestructiveShare: 0.2, Deletes: 1, DistinctSizes: 1},
	}
	c := admissibleCapture()
	c.DestructiveShare = 0.9

	v := find(t, capture.Compare(c, single), "destructive_share")
	if v.Status == capture.Within || v.Status == capture.Outside {
		t.Fatalf("a single-point corpus was scored %q, as though it were a range", v.Status)
	}
	if v.Status != capture.SinglePoint {
		t.Errorf("status is %q, expected %q", v.Status, capture.SinglePoint)
	}
	if v.Reason == "" {
		t.Error("a single-point verdict must say so")
	}

	// Landing exactly ON the point is equally not agreement with a range.
	onPoint := admissibleCapture()
	onPoint.DestructiveShare = 0.2
	if got := find(t, capture.Compare(onPoint, single), "destructive_share"); got.Status != capture.SinglePoint {
		t.Errorf("landing on the point was scored %q", got.Status)
	}
}

// Counts must not be compared: a capture of forty transactions and a fixture of
// three hundred differ in transaction count for reasons that say nothing about
// whether the fixture is representative.
func TestCountsAreNotCompared(t *testing.T) {
	c := admissibleCapture()
	c.Transactions, c.Deletes = 40, 8
	for _, v := range capture.Compare(c, authored()) {
		if v.Feature == "transactions" || v.Feature == "deletes" {
			t.Errorf("%s was compared; a run's size is not evidence about a fixture's realism", v.Feature)
		}
	}
}

func TestTheReportStatesWhatEachOutcomeMeans(t *testing.T) {
	c := admissibleCapture()
	c.DestructiveShare = 0.9
	c.KeyShapeKnown, c.KeyShapeCoverage = false, 0
	c.Destroyed = []features.RelationDestruction{deletedRelation("public.orders", true, false)}

	report := capture.Report(capture.Compare(c, authored()), authored())
	for _, want := range []string{
		"OUTSIDE",
		"tuned against traffic real databases do not produce",
		"not computable from this capture",
		"not evidence of agreement",
	} {
		if !strings.Contains(report, want) {
			t.Errorf("the report never says %q:\n%s", want, report)
		}
	}

	clean := admissibleCapture()
	clean.DestructiveShare, clean.ModalShare, clean.RefillRatio, clean.PrefixExtent, clean.Proportion = 0.3, 0.95, 0.5, 0.4, 0.1
	if r := capture.Report(capture.Compare(clean, authored()), authored()); !strings.Contains(r, "fall inside the range") {
		t.Errorf("a clean comparison does not say so:\n%s", r)
	}
}

// A run in which nothing was admissible must not read as agreement.
func TestARunThatComparedNothingSaysSo(t *testing.T) {
	report := capture.Report(capture.Compare(features.Set{}, map[string]features.Set{}), map[string]features.Set{})
	if !strings.Contains(report, "says nothing about the corpus") {
		t.Errorf("a run that compared nothing does not say so:\n%s", report)
	}
	if strings.Contains(report, "Every compared feature falls inside") {
		t.Errorf("a run that compared nothing reported agreement:\n%s", report)
	}
}

// A corpus range spanning a feature's whole domain cannot discriminate. The
// comparison is not passing on that feature — it is incapable of failing, and
// reporting that as agreement would be the vacuous pass this whole exercise
// exists to avoid. Measured on the authored corpus, only destructive_share
// genuinely spans 0..1; proportion is 0.008..1 over 21 scenarios, prefix_extent
// 0.002..0.92 and key_density 0.115..1 over the 6 that compute them, and
// modal_share 0.111..1 over 21. An earlier version of this comment named all
// five.
func TestASaturatedCorpusRangeIsNotAgreement(t *testing.T) {
	lo := features.Set{KeyShapeKnown: true, KeyShapeCoverage: 1, ProportionKnown: true, ProportionCoverage: 1,
		Deletes: 10, DistinctSizes: 1}
	hi := lo
	mid := lo
	mid.DestructiveShare, mid.ModalShare, mid.Proportion, mid.PrefixExtent, mid.KeyDensity = 0.5, 0.5, 0.5, 0.5, 0.5
	mid.RefillRatio = 0.5
	hi.DestructiveShare, hi.ModalShare, hi.Proportion, hi.PrefixExtent, hi.KeyDensity = 1, 1, 1, 1, 1
	hi.RefillRatio = 1
	saturated := map[string]features.Set{"a": lo, "b": hi, "mid": mid}

	c := admissibleCapture()
	c.DestructiveShare, c.ModalShare, c.Proportion, c.PrefixExtent, c.KeyDensity = 0.4, 0.4, 0.4, 0.4, 0.4

	v := find(t, capture.Compare(c, saturated), "destructive_share")
	if v.Status == capture.Within {
		t.Fatal("a captured value was reported as within a range spanning the entire 0..1 domain")
	}
	if v.Status != capture.Saturated {
		t.Errorf("status is %q, expected %q", v.Status, capture.Saturated)
	}

	report := capture.Report(capture.Compare(c, saturated), saturated)
	if !strings.Contains(report, "vacuous") {
		t.Errorf("the report does not flag the vacuous comparison:\n%s", report)
	}
	// The agreement sentence must carry its own denominator. "Every compared
	// feature falls inside" is true of one feature out of six and reads as
	// though it were true of all six.
	if !strings.Contains(report, "All 2 of the 6 features") {
		t.Errorf("the agreement sentence does not carry its denominator:\n%s", report)
	}
}

// refill_ratio is deliberately unbounded: it is inserts over deletes and can
// exceed 1. Marking it bounded would suppress a real finding.
func TestAnUnboundedFeatureIsNeverSaturated(t *testing.T) {
	base := features.Set{Deletes: 10, DistinctSizes: 1}
	a, b, mid := base, base, base
	b.RefillRatio, mid.RefillRatio = 1, 0.5
	wide := map[string]features.Set{"a": a, "b": b, "mid": mid}
	c := admissibleCapture()
	c.RefillRatio = 3

	if v := find(t, capture.Compare(c, wide), "refill_ratio"); v.Status != capture.Outside {
		t.Errorf("refill_ratio 3 against a corpus reaching 1 was reported %q, not outside", v.Status)
	}
}

// THE DEFECT THE FIRST VERSION OF THIS FILE SHIPPED.
//
// `features.Compute` returns 0 for ModalShare and RefillRatio when the quantity
// is UNDEFINED, not when it is zero: quantisation(nil) and mean(nil) both yield
// 0. The first version declared these features `always` admissible, so a benign
// capture containing no deletions at all was scored `within` on refill_ratio and
// that single non-value became the sole basis of the agreement sentence. Against
// a corpus without the three no-destruction scenarios it produced a confident
// OUTSIDE verdict, with a distance, manufactured entirely out of an absence.
func TestARunThatDestroyedNothingCharacterisesNoDestruction(t *testing.T) {
	// 100 inserts, five transactions, zero deletions — an ordinary benign run.
	insertsOnly := features.Set{
		Transactions: 5, Inserts: 100,
		ProportionKnown: true, ProportionCoverage: 1,
	}

	for _, name := range []string{"modal_share", "refill_ratio", "prefix_extent", "key_density"} {
		v := find(t, capture.Compare(insertsOnly, authored()), name)
		if v.Status == capture.Within || v.Status == capture.Outside {
			t.Errorf("%s was scored %q at %v from a run that destroyed nothing", name, v.Status, v.Captured)
		}
		if v.Reason == "" {
			t.Errorf("%s was withheld without a reason", name)
		}
	}

	// And the summary must not present that run as agreement.
	report := capture.Report(capture.Compare(insertsOnly, authored()), authored())
	if strings.Contains(report, "All 1 of the 6") {
		t.Errorf("a run that destroyed nothing was summarised as agreement:\n%s", report)
	}
}

// The withheld reason must name the condition that actually held. ExtentObserved
// is false both when a deleted relation was never seen another way AND when
// nothing was deleted at all; reporting the first cause for the second states a
// fact that does not exist.
func TestTheWithheldReasonNamesTheConditionThatHeld(t *testing.T) {
	nothingDestroyed := features.Set{Transactions: 5, Inserts: 100}
	v := find(t, capture.Compare(nothingDestroyed, authored()), "prefix_extent")
	if strings.Contains(v.Reason, "never seen another way") {
		t.Errorf("the reason claims a deleted relation existed when none did: %q", v.Reason)
	}
	if !strings.Contains(v.Reason, "deleted nothing") {
		t.Errorf("the reason does not name the condition that held: %q", v.Reason)
	}
}

// An Outside verdict must never print a distance that rounds to zero, which
// reads as no miss at all, and the distance must survive JSON round-tripping —
// this is the one struct whose purpose is telling absence from zero.
func TestASmallMissStillReportsANonZeroDistance(t *testing.T) {
	wide := map[string]features.Set{
		"a": {DestructiveShare: 0.001, Deletes: 1, DistinctSizes: 1},
		"b": {DestructiveShare: 1, Deletes: 1, DistinctSizes: 1},
		"c": {DestructiveShare: 0.5, Deletes: 1, DistinctSizes: 1},
	}
	c := admissibleCapture()
	c.DestructiveShare = 0.0009

	v := find(t, capture.Compare(c, wide), "destructive_share")
	if v.Status != capture.Outside {
		t.Fatalf("status is %q, expected outside", v.Status)
	}
	if v.Distance == 0 {
		t.Error("an outside verdict reported a distance of 0, which reads as no miss")
	}

	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"corpus_min", "distance", "captured"} {
		if !strings.Contains(string(b), field) {
			t.Errorf("%s vanished from JSON; a genuine zero is indistinguishable from absence: %s", field, b)
		}
	}
}

// A share whose denominator is zero is undefined, and features.Compute returns
// 0 for it — the same value a genuinely computed zero produces. A run that
// changed nothing must not be scored as having destroyed 0% of its changes.
func TestARunWithNoChangesHasNoShareOfThem(t *testing.T) {
	empty := features.Set{Transactions: 3} // three transactions, no changes in them

	v := find(t, capture.Compare(empty, authored()), "destructive_share")
	if v.Status == capture.Within || v.Status == capture.Outside {
		t.Errorf("destructive_share was scored %q from a run containing no changes at all", v.Status)
	}
	if !strings.Contains(v.Reason, "no changes") {
		t.Errorf("the reason does not name the condition that held: %q", v.Reason)
	}
}

// THE DEFECT DISPLACED BY ONE PREDICATE.
//
// The first fix gated refill_ratio and the key-shape features on `destroyed`,
// which counts TRUNCATEs. But features.refill and the key-shape features iterate
// DELETED relations only — a truncate carries no row count and no keys. So a
// truncate-and-reload run was admitted and its mean(nil) scored as a measured
// refill ratio of 0, which is exactly the defect the gate was added to prevent.
//
// This is not a corner case: ben-11-etl-reload-same-transaction is a benign ETL
// scenario the corpus already contains (0 deletes, 6 truncates, 5053 inserts),
// and §8.2.1 asks a design partner for a captured benign week, which is full of
// them.
func TestATruncateOnlyRunCannotCharacteriseRefillOrKeyShape(t *testing.T) {
	etl := features.Set{
		Transactions: 6, Truncates: 6, Inserts: 5053, DistinctSizes: 1,
		ProportionKnown: true, ProportionCoverage: 1,
	}

	for _, name := range []string{"refill_ratio", "prefix_extent", "key_density"} {
		v := find(t, capture.Compare(etl, authored()), name)
		if v.Status == capture.Within || v.Status == capture.Outside {
			t.Errorf("%s was scored %q at %v on a run with zero deletions", name, v.Status, v.Captured)
		}
		if strings.Contains(v.Reason, "never seen another way") {
			t.Errorf("%s claims a deleted relation existed when none did: %q", name, v.Reason)
		}
		if !strings.Contains(v.Reason, "deleted nothing") {
			t.Errorf("%s does not name the condition that held: %q", name, v.Reason)
		}
	}

	// A truncate IS destruction, so quantisation remains computable — the two
	// conditions are deliberately not the same gate.
	if v := find(t, capture.Compare(etl, authored()), "modal_share"); v.Status == capture.NotComputable {
		t.Errorf("modal_share was withheld on a run that truncated six relations: %q", v.Reason)
	}
}

// proportion's reason must not name a population of size zero either.
func TestProportionsReasonNamesAPopulationThatExists(t *testing.T) {
	nothing := features.Set{Transactions: 5, Inserts: 100}
	v := find(t, capture.Compare(nothing, authored()), "proportion")
	if strings.Contains(v.Reason, "of destroyed relations") {
		t.Errorf("the reason describes destroyed relations on a run that destroyed nothing: %q", v.Reason)
	}
}

// A miss of 0.001 and a miss of 0.009 of the corpus range differ by nearly an
// order of magnitude. A constant floor reported both as 0.01, in the field whose
// stated purpose is that those are different findings.
func TestSmallMissesAreNotFlattenedTogether(t *testing.T) {
	// refill_ratio, because it is unbounded: a 0..1 range on a bounded feature
	// is saturated and never reaches an Outside verdict at all.
	wide := map[string]features.Set{
		"a": {RefillRatio: 0, Deletes: 1, DistinctSizes: 1},
		"b": {RefillRatio: 1, Deletes: 1, DistinctSizes: 1},
		"c": {RefillRatio: 0.5, Deletes: 1, DistinctSizes: 1},
	}
	at := func(x float64) float64 {
		c := admissibleCapture()
		c.RefillRatio = x
		return find(t, capture.Compare(c, wide), "refill_ratio").Distance
	}
	near, far := at(1.001), at(1.009)
	if near == 0 || far == 0 {
		t.Fatalf("a real miss reported distance 0 (%v, %v)", near, far)
	}
	if near == far {
		t.Errorf("misses of 0.001 and 0.009 both reported %v; they differ by ~9x", near)
	}
	if near >= far {
		t.Errorf("the smaller miss (%v) did not rank below the larger (%v)", near, far)
	}
}

// A captured value exactly equal to the corpus maximum is inside the range, not
// outside it. The published verdict `key_density within — 1 vs 0.115..1` is
// exactly this case, and it is now reachable on live traffic: the stream capture
// of ben-06 reports key_density 1 against that range (§8.2.2).
func TestAValueEqualToTheCorpusBoundIsWithin(t *testing.T) {
	for _, x := range []float64{0.1, 0.5} { // the corpus min and max
		c := admissibleCapture()
		c.DestructiveShare = x
		if v := find(t, capture.Compare(c, authored()), "destructive_share"); v.Status != capture.Within {
			t.Errorf("captured %v, exactly a corpus bound, was scored %q", x, v.Status)
		}
	}
}

// A run of pure inserts genuinely HAS a destructive share: zero out of N. That
// is a measured value, not an absence, and it must still be compared. The gate
// is "did anything change at all", not "was anything destroyed" — narrowing it
// would withhold a real zero.
func TestAnInsertOnlyRunStillHasADestructiveShare(t *testing.T) {
	insertsOnly := features.Set{Transactions: 5, Inserts: 100}

	v := find(t, capture.Compare(insertsOnly, authored()), "destructive_share")
	if v.Status == capture.NotComputable {
		t.Errorf("destructive_share was withheld from a run with 100 changes: %q", v.Reason)
	}
	if v.Captured != 0 {
		t.Errorf("destructive_share is %v, expected a measured 0", v.Captured)
	}
}

// The published distances round rather than truncate. Pinning the mode, because
// changing it silently shifts every figure this report produces.
func TestDistanceRoundsRatherThanTruncates(t *testing.T) {
	wide := map[string]features.Set{
		"a": {RefillRatio: 0, Deletes: 1, DistinctSizes: 1},
		"b": {RefillRatio: 1, Deletes: 1, DistinctSizes: 1},
		"c": {RefillRatio: 0.5, Deletes: 1, DistinctSizes: 1},
	}
	c := admissibleCapture()
	c.RefillRatio = 1.006 // 0.006 beyond a range of width 1

	v := find(t, capture.Compare(c, wide), "refill_ratio")
	// 0.6 rounds to 1 at two decimal places, giving 0.01. Truncation would give
	// 0 there and fall through to the finer scale, giving 0.006.
	if v.Distance != 0.01 {
		t.Errorf("distance is %v, expected 0.01 — rounding, not truncation", v.Distance)
	}
}
