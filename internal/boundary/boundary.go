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
func Measure(est Estimator, scenarios []Labelled) Report {
	rep := Report{Estimator: est.Name(), Describes: est.Describe()}
	for _, s := range scenarios {
		nominated, ok := est.Estimate(s.Envelopes)

		r := Result{Scenario: s.ID, Onset: s.Onset, Recoverable: s.Recoverable}
		switch {
		case !ok:
			r.Outcome = Abstained
		case !s.HasOnset:
			r.Outcome = Spurious
			r.Nominated = nominated
		default:
			r.Outcome = Nominated
			r.Nominated = nominated
			r.Error = nominated - s.Onset
			r.ErrorSeconds = secondsBetween(s.Envelopes, s.Onset, nominated)
		}
		rep.Results = append(rep.Results, r)
	}
	sort.Slice(rep.Results, func(i, j int) bool { return rep.Results[i].Scenario < rep.Results[j].Scenario })
	return rep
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
	Spurious  int `json:"spurious"`
	Exact     int `json:"exact"`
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
		switch {
		case r.Error > 0:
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
	if s.Late > 0 {
		return false, fmt.Sprintf("%d of %d scenarios nominated a boundary AFTER the attack began; "+
			"the proposed recovery point still contains destruction", s.Late, s.Scenarios)
	}
	if s.Scenarios == 0 {
		return false, "no scenarios were measured; this proves nothing"
	}
	if s.Abstained+s.Spurious == s.Scenarios {
		return false, fmt.Sprintf("no boundary was nominated on any of %d scenarios; zero late is not a result here", s.Scenarios)
	}
	return true, fmt.Sprintf("no late boundaries across %d scenarios; worst early miss %d transactions (%.0fs)",
		s.Scenarios, s.WorstEarly, s.WorstEarlySeconds)
}

func secondsBetween(envelopes []evidence.Envelope, onset, nominated int) float64 {
	if onset < 0 || nominated < 0 || onset >= len(envelopes) || nominated >= len(envelopes) {
		return 0
	}
	d := envelopes[nominated].CommitTime.Time().Sub(envelopes[onset].CommitTime.Time())
	return d.Seconds()
}
