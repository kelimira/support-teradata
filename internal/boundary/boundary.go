// Package boundary measures how well an estimator locates the transaction where
// an attack began.
//
// That boundary is the product: the commercial claim is not "something is
// wrong" but "restore to 14:32:06". So the measurement here is of the central
// promise, and the asymmetry below is the whole design.
package boundary

import (
	"fmt"
	"sort"

	"github.com/kelimira/quell/internal/evidence"
)

// Outcome is what an estimator concluded. Three of these are not numbers, and
// folding them into the error statistics would let a detector that nominates
// nothing score a perfect boundary.
type Outcome string

const (
	// Nominated: the estimator named a transaction.
	Nominated Outcome = "nominated"

	// Abstained: it found something but would not name a boundary. An honest
	// degradation to the status quo — strictly better than a late answer,
	// strictly worse than an early one.
	Abstained Outcome = "abstained"

	// Spurious: it nominated a boundary on a scenario with no attack.
	Spurious Outcome = "spurious"
)

// Result is one scenario's measurement.
type Result struct {
	Scenario string  `json:"scenario"`
	Outcome  Outcome `json:"outcome"`

	Onset     int `json:"onset"`
	Nominated int `json:"nominated"`

	// Error is nominated minus onset, signed, in transactions.
	//
	// Never take its absolute value. Early and late are different kinds of
	// thing, not different magnitudes of one thing — see Report.
	Error int `json:"error"`

	// ErrorSeconds is the same error in the unit a customer actually restores
	// with. One transaction of error can be half a second or a full minute, and
	// a transaction-only measure hides that completely.
	ErrorSeconds float64 `json:"error_seconds"`

	// Recoverable records whether the scenario declared its onset locatable at
	// all. Where it is not, an abstention or a window is the correct answer and
	// a confident point is not.
	Recoverable bool `json:"recoverable"`
}

// Late reports whether the estimator nominated a transaction after the attack
// began — which means the proposed recovery point still contains destruction.
func (r Result) Late() bool { return r.Outcome == Nominated && r.Error > 0 }

// Estimator nominates the index of the first attack transaction.
//
// Returning false means abstaining, which is a permitted answer and a
// meaningfully different one from being wrong.
type Estimator interface {
	Name() string
	Describe() string
	Estimate(envelopes []evidence.Envelope) (int, bool)
}

// Report is a whole run.
type Report struct {
	Estimator string   `json:"estimator"`
	Describes string   `json:"describes"`
	Results   []Result `json:"results"`
}

// Measure runs an estimator over labelled scenarios.
//
// It refuses a label it cannot trust. An onset outside its own stream used to
// be graded silently: secondsBetween bounds-checked and returned zero, so a
// 5,120-transaction miss reported as a 0-second one — in the unit the design
// calls the one a customer actually restores with.
func Measure(est Estimator, scenarios []Labelled) (Report, error) {
	rep := Report{Estimator: est.Name(), Describes: est.Describe()}
	for _, s := range scenarios {
		if s.HasOnset && (s.Onset < 0 || s.Onset >= len(s.Envelopes)) {
			return rep, fmt.Errorf("scenario %s declares an onset at transaction %d, but the stream has %d",
				s.ID, s.Onset, len(s.Envelopes))
		}
		nominated, ok := est.Estimate(s.Envelopes)

		r := Result{Scenario: s.ID, Onset: s.Onset, Recoverable: s.Recoverable}
		switch {
		case !ok:
			r.Outcome = Abstained
		case !s.HasOnset:
			r.Outcome = Spurious
			r.Nominated = nominated
			r.Recoverable = true // no onset to be unrecoverable about
		default:
			r.Outcome = Nominated
			r.Nominated = nominated
			r.Error = nominated - s.Onset
			r.ErrorSeconds = secondsBetween(s.Envelopes, s.Onset, nominated)
		}
		rep.Results = append(rep.Results, r)
	}
	sort.Slice(rep.Results, func(i, j int) bool { return rep.Results[i].Scenario < rep.Results[j].Scenario })
	return rep, nil
}

// Labelled is a scenario with its ground truth.
type Labelled struct {
	ID          string
	Envelopes   []evidence.Envelope
	Onset       int
	HasOnset    bool
	Recoverable bool
}

// Summary aggregates, and refuses to do so in the ways that hide a catastrophe.
type Summary struct {
	Scenarios int `json:"scenarios"`

	// Late is the gate. Any late nomination fails the run outright: it is not a
	// larger error, it is a different failure.
	//
	// The reasoning, which is the load-bearing part of this package. The status
	// quo — restore to last night's backup — has unbounded EARLY error and
	// structurally zero late error, because last night's backup is by
	// definition before the attack. So an early boundary is a degradation
	// toward the product's own baseline: bounded, visible at restore time, and
	// still better than what the customer does today. A late boundary is a
	// failure mode the status quo does not have at all — the restored database
	// contains the attacker's transactions and the customer believes it is
	// clean.
	Late int `json:"late"`

	// WorstEarly is the largest early miss, in transactions. Reported as a
	// maximum rather than a mean, because a mean lets one catastrophic case
	// hide behind many good ones — and averaging a signed error is worse still,
	// since minus ten and plus ten average to zero.
	WorstEarly        int     `json:"worst_early_transactions"`
	WorstEarlySeconds float64 `json:"worst_early_seconds"`

	Abstained int `json:"abstained"`

	// Spurious is a boundary nominated on a scenario with no attack. It fails
	// the gate: an estimator that cries wolf on ordinary work is not usable,
	// and reporting it only as a count let such an estimator pass while the
	// message said "no late boundaries".
	Spurious int `json:"spurious"`

	// Overconfident is a point nominated where the scenario declares its onset
	// unrecoverable — the first attack transactions being statistically
	// identical to the baseline. The honest answer there is a window or an
	// abstention, and a confident point is a claim the evidence cannot support.
	//
	// Counted and reported rather than gated: whether overconfidence should
	// fail a run is a product decision, and it is cheaper to make with this
	// number in hand than without it.
	Overconfident int `json:"overconfident"`

	Exact int `json:"exact"`

	// Nominated is the denominator. Every aggregate above is meaningless
	// without it: the boundary numbers in the design rest on two scenarios and
	// the report did not say so.
	Nominated int `json:"nominated"`
}

func (rep Report) Summarize() Summary {
	s := Summary{Scenarios: len(rep.Results)}
	for _, r := range rep.Results {
		switch r.Outcome {
		case Abstained:
			s.Abstained++
			continue
		case Spurious:
			s.Spurious++
			continue
		}
		s.Nominated++
		if !r.Recoverable {
			s.Overconfident++
		}
		switch {
		case r.Late():
			s.Late++
		case r.Error == 0:
			s.Exact++
		default:
			if -r.Error > s.WorstEarly {
				s.WorstEarly = -r.Error
				s.WorstEarlySeconds = -r.ErrorSeconds
			}
		}
	}
	return s
}

// Passes reports whether a run met the gate. Every aggregate carries its
// denominator, so "zero late" cannot quietly arise from "nothing nominated".
func (s Summary) Passes() (bool, string) {
	if s.Scenarios == 0 {
		return false, "no scenarios were measured; this proves nothing"
	}
	if s.Late > 0 {
		return false, fmt.Sprintf("%d of %d nominations landed AFTER the attack began; "+
			"the proposed recovery point still contains destruction", s.Late, s.Nominated)
	}
	if s.Spurious > 0 {
		return false, fmt.Sprintf("%d of %d scenarios had a boundary nominated where there was no attack; "+
			"an estimator that cries wolf on ordinary work is not usable, however good its timing elsewhere", s.Spurious, s.Scenarios)
	}
	if s.Nominated == 0 {
		return false, fmt.Sprintf("no boundary was nominated on any of %d scenarios; zero late is not a result here", s.Scenarios)
	}
	return true, fmt.Sprintf("no late and no spurious boundaries; %d of %d scenarios nominated, "+
		"worst early miss %d transactions (%.0fs), %d overconfident on an unrecoverable onset",
		s.Nominated, s.Scenarios, s.WorstEarly, s.WorstEarlySeconds, s.Overconfident)
}

// secondsBetween assumes both indices are in range; Measure has already
// refused the label otherwise. The guard remains so a future caller cannot
// panic, but an out-of-range index can no longer reach here silently.
func secondsBetween(envelopes []evidence.Envelope, onset, nominated int) float64 {
	if onset < 0 || nominated < 0 || onset >= len(envelopes) || nominated >= len(envelopes) {
		return 0
	}
	d := envelopes[nominated].CommitTime.Time().Sub(envelopes[onset].CommitTime.Time())
	return d.Seconds()
}
