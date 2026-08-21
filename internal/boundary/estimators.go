package boundary

import (
	"fmt"

	"github.com/kelimira/quell/internal/evidence"
)

// Two deliberately simple estimators, neither proposed as the answer.
//
// They exist as controls. A harness that reports "boundary error zero" without
// ever having been shown a wrong answer is a claim about the check, not about
// the estimator — which is exactly how the corpus came to assert boundary
// coverage it did not have.

// FirstDestructive nominates the first transaction containing a deletion or a
// truncation.
//
// The naive answer, and the one every malicious scenario in the original corpus
// scored perfectly on, because they all began at transaction zero. Against a
// stream with ordinary traffic in front of it, it is early by the entire
// baseline: applications delete routinely, and a cancelled order is not an
// attack.
// Both estimators sort by commit position before reading anything.
//
// Neither did, and both were order-dependent as a result: on a shuffled replay
// FirstDestructive returned 1 instead of 0 on mix-02, and threshold-20 returned
// 32 instead of 134. A boundary is an INDEX INTO A SEQUENCE, so an estimator
// that does not establish the sequence is reporting a position in whatever order
// its caller happened to have.
//
// internal/features has done this since a permutation test caught the same class
// of defect there -- "a shuffled replay reported a negative span, silently".
// This package had neither the sort nor the test.
type FirstDestructive struct{}

func (FirstDestructive) Name() string { return "first-destructive" }
func (FirstDestructive) Describe() string {
	return "nominates the first transaction containing any deletion; early by the whole baseline, because ordinary applications delete"
}

func (FirstDestructive) Estimate(envelopes []evidence.Envelope) (int, bool) {
	envelopes = evidence.SortedByCommit(envelopes)
	for i, e := range envelopes {
		if destructive(e) > 0 {
			return i, true
		}
	}
	return 0, false
}

// FirstThresholdCrossing nominates the first transaction whose destructive
// count exceeds a fixed threshold.
//
// This is the shape the design predicted would fail, and it is here to prove
// the harness catches it: against a ramp it nominates where the threshold
// tripped rather than where the attack began, so the recovery point it proposes
// still contains the early destruction.
type FirstThresholdCrossing struct{ Threshold int }

func (f FirstThresholdCrossing) Name() string {
	return fmt.Sprintf("threshold-%d", f.Threshold)
}
func (f FirstThresholdCrossing) Describe() string {
	return fmt.Sprintf("nominates the first transaction deleting more than %d rows; late on any attack that ramps", f.Threshold)
}

func (f FirstThresholdCrossing) Estimate(envelopes []evidence.Envelope) (int, bool) {
	envelopes = evidence.SortedByCommit(envelopes)
	for i, e := range envelopes {
		if destructive(e) > f.Threshold {
			return i, true
		}
	}
	return 0, false
}

func destructive(e evidence.Envelope) int {
	n := 0
	for _, c := range e.Changes {
		if c.Operation == evidence.OpDelete || c.Operation == evidence.OpTruncate {
			n++
		}
	}
	return n
}
