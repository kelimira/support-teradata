package boundary_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/kelimira/quell/internal/boundary"
	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
)

func labelled(t *testing.T) []boundary.Labelled {
	t.Helper()
	var out []boundary.Labelled
	for _, s := range corpus.All() {
		if s.Expect.Onset == nil {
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
		out = append(out, boundary.Labelled{
			ID: s.ID, Envelopes: envelopes,
			Onset: s.Expect.Onset.TransactionIndex, HasOnset: true,
			Recoverable: s.Expect.Onset.Recoverable,
		})
	}
	if len(out) == 0 {
		t.Fatal("no scenario declares an onset; the measurement would be vacuous")
	}
	return out
}

// The positive control. A harness that has never reported a wrong answer is an
// assumption, and this is the estimator whose wrongness we know the direction
// of: early, by the entire baseline.
func TestHarnessReportsTheNaiveEstimatorAsEarly(t *testing.T) {
	rep := boundary.Measure(boundary.FirstDestructive{}, labelled(t))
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
}

// The failure that matters, and the one the design predicted. A threshold
// nominates where it tripped rather than where the attack began, so the
// recovery point it proposes still contains destruction.
func TestHarnessCatchesALateBoundary(t *testing.T) {
	rep := boundary.Measure(boundary.FirstThresholdCrossing{Threshold: 20}, labelled(t))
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
