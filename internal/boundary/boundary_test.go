package boundary_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/boundary"
	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
)

func labelled(t *testing.T) []boundary.Labelled {
	t.Helper()
	var out []boundary.Labelled
	withOnset := 0
	for _, s := range corpus.All() {
		// Benign scenarios are boundary negatives for free. Skipping them, as
		// an earlier version did, made Spurious unreachable — so a control that
		// exists to catch an estimator crying wolf could never fire.
		if s.Expect.Onset == nil && s.Kind != corpus.KindBenign {
			continue
		}
		f, err := os.Open(filepath.Join("../../testdata/corpus", s.ID+".ndjson"))
		if err != nil {
			t.Fatal(err)
		}
		envelopes, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}

		l := boundary.Labelled{ID: s.ID, Envelopes: envelopes}
		if s.Expect.Onset != nil {
			l.Onset = s.Expect.Onset.TransactionIndex
			l.HasOnset = true
			l.Recoverable = s.Expect.Onset.Recoverable
			withOnset++
		}
		out = append(out, l)
	}
	if withOnset == 0 {
		t.Fatal("no scenario declares an onset; the measurement would be vacuous")
	}
	return out
}

// The positive control. A harness that has never reported a wrong answer is an
// assumption, and this is the estimator whose wrongness we know the direction
// of: early, by the entire baseline.
func TestHarnessReportsTheNaiveEstimatorAsEarly(t *testing.T) {
	rep, err := boundary.Measure(boundary.FirstDestructive{}, labelled(t))
	if err != nil {
		t.Fatal(err)
	}
	sum := rep.Summarize()

	if sum.WorstEarly == 0 {
		t.Fatal("the naive estimator was not reported as early; the harness is not measuring anything")
	}
	if sum.Late > 0 {
		t.Errorf("the naive estimator was reported late on %d scenarios, which it cannot be", sum.Late)
	}
	for _, r := range rep.Results {
		t.Logf("%-38s onset=%3d nominated=%3d error=%+4d (%+.0fs)", r.Scenario, r.Onset, r.Nominated, r.Error, r.ErrorSeconds)
	}
	t.Logf("worst early miss: %d transactions (%.0fs)", sum.WorstEarly, sum.WorstEarlySeconds)

	// And it does NOT pass the gate, for a reason the early-miss figure does not
	// show: it nominates a boundary on almost every benign window.
	//
	// This assertion exists because the fact was missing from the record. The
	// test above checks WorstEarly and Late and never asked Passes(), so
	// "never late by construction" -- which is true -- got quoted as though the
	// estimator were a usable conservative fallback. It is not one: an
	// unconditional FirstDestructive proposes a recovery point on ordinary
	// purge traffic, which is the false-positive failure one level down from
	// the one this product exists to prevent.
	ok, why := sum.Passes()
	if ok {
		t.Error("the naive estimator now PASSES the gate. That is a real change in what " +
			"the control means -- it was kept as an example of an estimator that is safe " +
			"on timing and unusable in practice, and a passing control cannot play that role")
	}
	if sum.Spurious == 0 {
		t.Error("the naive estimator nominated on no benign scenario. Either the benign " +
			"corpus has stopped containing deletions, or this control has changed meaning")
	}
	t.Logf("does not pass the gate, as intended: %s", why)
	t.Logf("spurious on %d of %d graded scenarios; nominated on %d",
		sum.Spurious, sum.Scenarios, sum.Nominated)
}

// The failure that matters, and the one the design predicted. A threshold
// nominates where it tripped rather than where the attack began, so the
// recovery point it proposes still contains destruction.
func TestHarnessCatchesALateBoundary(t *testing.T) {
	rep, err := boundary.Measure(boundary.FirstThresholdCrossing{Threshold: 20}, labelled(t))
	if err != nil {
		t.Fatal(err)
	}
	sum := rep.Summarize()

	for _, r := range rep.Results {
		t.Logf("%-38s onset=%3d nominated=%3d error=%+4d (%+.0fs) %s", r.Scenario, r.Onset, r.Nominated, r.Error, r.ErrorSeconds, r.Outcome)
	}

	if sum.Late == 0 {
		t.Fatal("a threshold estimator was not reported late on any scenario. Either the corpus has no ramp, " +
			"or the harness cannot detect the failure it exists to detect")
	}
	ok, why := sum.Passes()
	if ok {
		t.Error("a run containing a late boundary passed the gate")
	}
	t.Logf("gate correctly failed: %s", why)
}

// Late is a category, not a magnitude. A run with one late boundary must fail
// however small that lateness is, and however good the rest of the run was.
func TestOneLateBoundaryFailsTheWholeRun(t *testing.T) {
	rep := boundary.Report{Results: []boundary.Result{
		{Scenario: "a", Outcome: boundary.Nominated, Onset: 100, Nominated: 40, Error: -60},
		{Scenario: "b", Outcome: boundary.Nominated, Onset: 100, Nominated: 100, Error: 0},
		{Scenario: "c", Outcome: boundary.Nominated, Onset: 100, Nominated: 101, Error: 1},
	}}
	sum := rep.Summarize()
	if sum.Late != 1 {
		t.Fatalf("counted %d late", sum.Late)
	}
	if ok, _ := sum.Passes(); ok {
		t.Error("a run with a one-transaction late boundary passed; late is a category, not a magnitude")
	}
	// And the signed errors must not have cancelled: -60 and +1 average near
	// zero, which is exactly the catastrophe-hiding shape.
	if sum.WorstEarly != 60 {
		t.Errorf("worst early is %d; a mean would have hidden it", sum.WorstEarly)
	}
}

// Zero late must not be reachable by nominating nothing.
func TestAbstainingEverywhereIsNotAPass(t *testing.T) {
	rep := boundary.Report{Results: []boundary.Result{
		{Scenario: "a", Outcome: boundary.Abstained},
		{Scenario: "b", Outcome: boundary.Abstained},
	}}
	sum := rep.Summarize()
	if sum.Late != 0 {
		t.Fatal("abstention is not lateness")
	}
	if ok, why := sum.Passes(); ok {
		t.Error("abstaining on everything passed the gate")
	} else {
		t.Logf("correctly refused: %s", why)
	}
}

// An estimator that nominates a boundary on ordinary work is not usable,
// however good its timing elsewhere. The control existed and could not fire:
// benign scenarios were skipped before reaching the harness.
func TestNominatingOnBenignWorkFailsTheGate(t *testing.T) {
	// A threshold low enough to trip on a routine purge.
	rep, err := boundary.Measure(boundary.FirstThresholdCrossing{Threshold: 1}, labelled(t))
	if err != nil {
		t.Fatal(err)
	}
	sum := rep.Summarize()

	if sum.Spurious == 0 {
		t.Fatal("no spurious nomination on any benign scenario; the control still cannot fire")
	}
	t.Logf("%d spurious nominations across %d scenarios", sum.Spurious, sum.Scenarios)

	if ok, why := sum.Passes(); ok {
		t.Error("an estimator that nominated on benign work passed the gate")
	} else if !strings.Contains(why, "no attack") {
		t.Errorf("the failure message does not name the spurious nominations: %s", why)
	}
}

// The census must be readable: every aggregate needs its denominator, and the
// boundary numbers in the design rest on a handful of scenarios.
func TestSummaryReportsItsDenominator(t *testing.T) {
	rep, err := boundary.Measure(boundary.FirstDestructive{}, labelled(t))
	if err != nil {
		t.Fatal(err)
	}
	sum := rep.Summarize()

	if sum.Nominated+sum.Abstained+sum.Spurious != sum.Scenarios {
		t.Errorf("the census does not account for every scenario: %d nominated + %d abstained + %d spurious != %d",
			sum.Nominated, sum.Abstained, sum.Spurious, sum.Scenarios)
	}
	if sum.Nominated == 0 {
		t.Fatal("nothing was nominated; the denominator would be meaningless")
	}
	_, why := sum.Passes()
	if !strings.Contains(why, "of") {
		t.Errorf("the summary message omits its denominator: %s", why)
	}
	t.Logf("%d scenarios: %d nominated, %d abstained, %d spurious, %d overconfident",
		sum.Scenarios, sum.Nominated, sum.Abstained, sum.Spurious, sum.Overconfident)
}

// Recoverable was written and never read. mix-02 declares its onset
// unrecoverable, so a confident point on it is a claim the evidence cannot
// support, and the census now says so.
func TestOverconfidenceOnAnUnrecoverableOnsetIsCounted(t *testing.T) {
	rep, err := boundary.Measure(boundary.FirstThresholdCrossing{Threshold: 20}, labelled(t))
	if err != nil {
		t.Fatal(err)
	}
	sum := rep.Summarize()

	if sum.Overconfident == 0 {
		t.Fatal("a confident point on mix-02, whose onset is declared unrecoverable, was not counted")
	}
	t.Logf("%d confident nominations on an onset the corpus says cannot be located", sum.Overconfident)
}

// A label that has quietly stopped describing its fixture is worse than no
// label, because a measurement is computed from it. The harness now refuses one
// rather than grading it.
func TestAnOnsetOutsideItsStreamIsRefused(t *testing.T) {
	scenarios := labelled(t)
	var one boundary.Labelled
	for _, s := range scenarios {
		if s.HasOnset {
			one = s
			break
		}
	}
	if one.ID == "" {
		t.Fatal("no scenario declares an onset; this test would prove nothing")
	}

	one.Onset = len(one.Envelopes) + 5000
	if _, err := boundary.Measure(boundary.FirstDestructive{}, []boundary.Labelled{one}); err == nil {
		t.Fatal("an onset beyond the end of its own stream was graded rather than refused")
	} else {
		t.Logf("correctly refused: %v", err)
	}
}

// The denominator the design quotes, asserted rather than stated in prose.
//
// It went stale once already: a benign scenario was added and the count was not
// revisited, so a document said thirteen while the harness saw fourteen. A
// number in prose drifts; a number in a test does not.
func TestTheDocumentedDenominatorHolds(t *testing.T) {
	scenarios := labelled(t)

	withOnset, benign := 0, 0
	for _, s := range scenarios {
		if s.HasOnset {
			withOnset++
		} else {
			benign++
		}
	}
	if withOnset != 2 {
		t.Errorf("%d scenarios declare an onset; docs/design/features.md §6.4.3 says two, and the error "+
			"figures rest entirely on them", withOnset)
	}
	if total := withOnset + benign; total != len(scenarios) {
		t.Errorf("census does not add up: %d + %d != %d", withOnset, benign, len(scenarios))
	}
	t.Logf("%d scenarios reach the harness: %d with an onset, %d benign", len(scenarios), withOnset, benign)
}
