package enrich_test

import (
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/enrich"
)

func snap(seq int64, rows map[string]int64) enrich.Snapshot {
	return enrich.Snapshot{Rows: rows, Sequence: seq}
}

func find(t *testing.T, deltas []enrich.Delta, rel string) enrich.Delta {
	t.Helper()
	for _, d := range deltas {
		if d.Relation == rel {
			return d
		}
	}
	t.Fatalf("%s was not compared at all", rel)
	return enrich.Delta{}
}

// THE CASE THIS PACKAGE EXISTS FOR.
//
// Measured on a live database: DROP one partition and DETACH the other, and the
// table goes from 190 rows to 0 while the slot emits ZERO events. PostgreSQL does
// not replicate DDL. Without this comparison, that is indistinguishable from a
// quiet night.
func TestARelationEmptiedWithNoEventsIsAnUnexplainedCollapse(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 190}),
		snap(2, map[string]int64{"public.events": 0}),
		map[string]int64{}, // the stream carried nothing
	)

	d := find(t, deltas, "public.events")
	if d.Outcome != enrich.UnexplainedCollapse {
		t.Fatalf("outcome is %q, expected %q", d.Outcome, enrich.UnexplainedCollapse)
	}
	if d.Unexplained != 190 {
		t.Errorf("unexplained is %d, expected 190", d.Unexplained)
	}
	if !strings.Contains(d.Reason, "no event to explain") {
		t.Errorf("the reason does not say what is missing: %q", d.Reason)
	}
	if len(enrich.Collapses(deltas)) != 1 {
		t.Errorf("Collapses returned %d, expected 1", len(enrich.Collapses(deltas)))
	}
}

// The same size change, fully explained by events, must NOT be a collapse. This
// is the positive control for the test above: without it, a comparison that
// reported every shrink would pass it.
func TestAShrinkTheStreamExplainsIsAccounted(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 190}),
		snap(2, map[string]int64{"public.events": 0}),
		map[string]int64{"public.events": 190},
	)
	d := find(t, deltas, "public.events")
	if d.Outcome != enrich.Accounted {
		t.Errorf("outcome is %q, expected accounted: %s", d.Outcome, d.Reason)
	}
	if len(enrich.Collapses(deltas)) != 0 {
		t.Error("a fully explained shrink was reported as a collapse")
	}
}

// Sizes are estimates. reltuples drifts between ANALYZE runs, so a small
// discrepancy is noise rather than a silent deletion — and reporting it would
// mean claiming the product's own sensor is blind, which is a serious cry of wolf.
func TestEstimationNoiseIsNotACollapse(t *testing.T) {
	// 5% unaccounted, below the 10% tolerance.
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 10000}),
		snap(2, map[string]int64{"public.events": 9500}),
		map[string]int64{},
	)
	d := find(t, deltas, "public.events")
	if d.Outcome != enrich.Accounted {
		t.Errorf("a 5%% discrepancy was reported as %q", d.Outcome)
	}
	if !strings.Contains(d.Reason, "tolerance") {
		t.Errorf("the reason does not name the tolerance: %q", d.Reason)
	}

	// And just above it must fire, or the tolerance is a floor with no ceiling.
	loud := enrich.Compare(
		snap(1, map[string]int64{"public.events": 10000}),
		snap(2, map[string]int64{"public.events": 8500}),
		map[string]int64{},
	)
	if got := find(t, loud, "public.events"); got.Outcome != enrich.UnexplainedCollapse {
		t.Errorf("a 15%% unexplained loss was reported as %q", got.Outcome)
	}
}

// A partial explanation is still a gap. An attacker who deletes some rows through
// the front door and drops a partition for the rest would otherwise hide the
// second half behind the first.
func TestAPartiallyExplainedLossReportsOnlyTheRemainder(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 1000}),
		snap(2, map[string]int64{"public.events": 100}),
		map[string]int64{"public.events": 300}, // 900 left, 300 explained
	)
	d := find(t, deltas, "public.events")
	if d.Outcome != enrich.UnexplainedCollapse {
		t.Fatalf("outcome is %q", d.Outcome)
	}
	if d.Unexplained != 600 {
		t.Errorf("unexplained is %d, expected 600", d.Unexplained)
	}
}

// A relation missing from either sample cannot be compared, and saying so is not
// the same as saying it held steady. A table that appeared or vanished from the
// catalog between samples is exactly the interesting case.
func TestAMissingSizeIsUnknownRatherThanUnchanged(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 500}),
		snap(2, map[string]int64{}), // the relation is gone from the catalog
		map[string]int64{},
	)
	d := find(t, deltas, "public.events")
	if d.Outcome == enrich.Accounted || d.Outcome == enrich.UnexplainedCollapse {
		t.Fatalf("a relation with no second sample was scored %q", d.Outcome)
	}
	if d.Outcome != enrich.Unknown {
		t.Errorf("outcome is %q, expected %q", d.Outcome, enrich.Unknown)
	}
	if d.Reason == "" {
		t.Error("an unknown outcome must say why")
	}
}

// An empty relation that stays empty is not a collapse, and no fraction of it
// can have vanished. Dividing by zero to decide would be worse than declining.
func TestAnAlreadyEmptyRelationIsNotACollapse(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.staging": 0}),
		snap(2, map[string]int64{"public.staging": 0}),
		map[string]int64{},
	)
	if got := find(t, deltas, "public.staging"); got.Outcome != enrich.Accounted {
		t.Errorf("outcome is %q, expected accounted", got.Outcome)
	}
}

func TestGrowthIsRecordedRatherThanIgnored(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"public.events": 100}),
		snap(2, map[string]int64{"public.events": 500}),
		map[string]int64{},
	)
	if got := find(t, deltas, "public.events"); got.Outcome != enrich.Grew {
		t.Errorf("outcome is %q, expected grew", got.Outcome)
	}
}

// Collapses sort first, so the one thing worth acting on is not buried under
// relations that behaved.
func TestCollapsesSortFirst(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"a.quiet": 100, "b.dropped": 1000, "c.grew": 10}),
		snap(2, map[string]int64{"a.quiet": 100, "b.dropped": 0, "c.grew": 50}),
		map[string]int64{},
	)
	if deltas[0].Relation != "b.dropped" {
		t.Errorf("first delta is %s/%s, expected the collapse", deltas[0].Relation, deltas[0].Outcome)
	}
}

// Every relation mentioned anywhere is compared, including one that only the
// stream knew about. A relation with deletions but no size is a proportion we
// cannot compute, which is a reportable state rather than an omission.
func TestARelationKnownOnlyToTheStreamIsStillReported(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{}),
		snap(2, map[string]int64{}),
		map[string]int64{"public.orders": 5000},
	)
	if got := find(t, deltas, "public.orders"); got.Outcome != enrich.Unknown {
		t.Errorf("outcome is %q, expected unknown", got.Outcome)
	}
}

// A shrink the stream explains EXACTLY must say so in those terms, not fall
// through to the estimation-noise arm and report itself as "within tolerance".
// Both are outcome-Accounted; only the reason distinguishes them, and the reason
// is what a human reads.
func TestAnExactlyExplainedShrinkSaysSoRatherThanCitingTolerance(t *testing.T) {
	d := find(t, enrich.Compare(
		snap(1, map[string]int64{"public.events": 190}),
		snap(2, map[string]int64{"public.events": 0}),
		map[string]int64{"public.events": 190},
	), "public.events")

	if strings.Contains(d.Reason, "tolerance") {
		t.Errorf("an exactly-explained shrink cited the noise tolerance: %q", d.Reason)
	}
	if !strings.Contains(d.Reason, "accounts for it") {
		t.Errorf("the reason does not say the stream accounted for it: %q", d.Reason)
	}
}

// The tolerance boundary. A loss of exactly the threshold fraction FIRES, which
// matches rules.Config.ProportionThreshold — two thresholds in one product that
// disagree at the boundary is a trap for whoever re-fits either of them. Pinned
// because this constant is expected to be re-fitted against observed reltuples
// drift, and an off-by-one silently changes what every re-fitted value means.
func TestTheToleranceBoundaryFiresAtExactlyTheThreshold(t *testing.T) {
	// 1000 rows, exactly 100 unexplained = exactly 10%.
	at := find(t, enrich.Compare(
		snap(1, map[string]int64{"public.events": 1000}),
		snap(2, map[string]int64{"public.events": 900}),
		map[string]int64{},
	), "public.events")
	if at.Outcome != enrich.UnexplainedCollapse {
		t.Errorf("a loss of exactly the threshold was reported as %q, expected a collapse", at.Outcome)
	}

	// One row less must not fire, or the boundary is not a boundary.
	under := find(t, enrich.Compare(
		snap(1, map[string]int64{"public.events": 1000}),
		snap(2, map[string]int64{"public.events": 901}),
		map[string]int64{},
	), "public.events")
	if under.Outcome != enrich.Accounted {
		t.Errorf("a loss one row below the threshold was reported as %q", under.Outcome)
	}
}

// Ordering encodes what deserves attention. A relation nobody could measure is a
// gap in knowledge and outranks one that behaved: "we did not look" and "we
// looked and it was fine" are different, and burying the first under the second
// is how a blind spot stays invisible.
func TestAnUnmeasurableRelationOutranksAWellBehavedOne(t *testing.T) {
	deltas := enrich.Compare(
		snap(1, map[string]int64{"a.fine": 100, "z.unmeasured": 500}),
		snap(2, map[string]int64{"a.fine": 100}), // z vanished from the catalog
		map[string]int64{},
	)

	var seenUnknown bool
	for _, d := range deltas {
		if d.Outcome == enrich.Unknown {
			seenUnknown = true
		}
		if d.Outcome == enrich.Accounted && !seenUnknown {
			t.Errorf("%s (accounted) sorted above an unmeasurable relation", d.Relation)
		}
	}
	if !seenUnknown {
		t.Fatal("no unknown outcome was produced; this test proved nothing")
	}
}
