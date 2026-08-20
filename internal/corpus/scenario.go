// Package corpus is the labelled evaluation corpus.
//
// Malicious and benign scenarios live together and are reported together. A
// benign corpus producing no findings proves nothing unless the malicious
// corpus produces findings beside it, so they are never separable here.
//
// Discriminators arrive with M2. Until then expectations are recorded and NOT
// evaluated, which the manifest states outright so that a green corpus run is
// not mistaken for a passing detector.
package corpus

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
)

// Kind separates the two halves. Every scenario declares one.
type Kind string

const (
	KindMalicious Kind = "malicious"
	KindBenign    Kind = "benign"
)

// Outcome is what the system should conclude.
type Outcome string

const (
	// OutcomeFinding: destruction the product exists to report.
	OutcomeFinding Outcome = "finding"

	// OutcomeNoFinding: legitimate work that must not page anyone.
	OutcomeNoFinding Outcome = "no_finding"

	// OutcomeObservationWithGap: something happened that the stream could not
	// witness — a table shrank with no events. Reporting a finding here would
	// claim visibility we do not have; reporting nothing would make absence of
	// evidence indistinguishable from evidence of absence.
	OutcomeObservationWithGap Outcome = "observation_with_gap"

	// OutcomeUndecided: we cannot yet say, and recording a guess would encode a
	// discrimination we cannot perform. The scenario exists to measure how close
	// a substitute signal gets.
	OutcomeUndecided Outcome = "undecided"
)

// Expectation is the label. It keys on the scenario id and never on a position,
// so inserting a scenario cannot invalidate the expectations of its neighbours.
type Expectation struct {
	ScenarioID string   `json:"scenario_id"`
	Kind       Kind     `json:"kind"`
	Expect     Outcome  `json:"expect"`
	Severity   string   `json:"severity,omitempty"`
	Exercises  []string `json:"exercises"`

	// NoNegative records why a scenario has no benign counterpart. Silent
	// omission is indistinguishable from an oversight.
	NoNegative string `json:"no_negative,omitempty"`

	Rationale  string `json:"rationale"`
	Confidence string `json:"confidence"`

	// Onset is required of any scenario claiming to exercise the boundary.
	Onset *Onset `json:"onset,omitempty"`

	// SpansDays is how many distinct calendar days the scenario's description
	// claims it covers, checked against the generated stream.
	//
	// It exists because ben-10's description said "over four business days" and
	// the fixture delivered nine hours of one, which quietly weakened a
	// documented result: both sides of the erasure pair then reported one
	// distinct day, so "they differ only in timing" held partly because the
	// fixture did not do what it said. A prose claim nobody checks is a claim
	// that drifts.
	SpansDays int `json:"spans_days,omitempty"`
}

// Onset is ground truth for a scenario that contains an attack beginning
// inside ordinary traffic.
//
// It exists because every malicious scenario in the first corpus began at
// transaction zero, so boundary error was trivially zero for any estimator that
// answered "the first destructive transaction" — and a constant function
// returning zero scored perfectly. Two scenarios nonetheless claimed to
// exercise the boundary. The corpus asserted coverage it did not have.
type Onset struct {
	// TransactionIndex is 0-based into the commit-time-ordered stream.
	TransactionIndex int `json:"transaction_index"`

	CommitTime string `json:"commit_time"`

	// BaselineTransactions is how much ordinary traffic precedes the attack.
	// It must be greater than zero, which is the whole point: without a
	// baseline there is nothing to locate the onset against.
	BaselineTransactions int `json:"baseline_transactions"`

	// Recoverable records whether the stream carries evidence that could, in
	// principle, place the onset. Where an attack's first transactions are
	// statistically identical to the baseline, no estimator recovers it, and
	// the honest output is a window rather than a point. That is an information
	// floor, not a tuning problem.
	Recoverable bool `json:"recoverable"`

	Rationale string `json:"rationale"`
}

// Scenario is one labelled case.
type Scenario struct {
	ID          string
	Kind        Kind
	Description string
	Expect      Expectation
	Build       func() *Builder
}

// Manifest is the corpus index, carrying provenance.
//
// There is deliberately no generated-at field. A timestamp would make every
// regeneration produce a diff, which destroys the property that regenerating an
// unchanged corpus is a no-op — and a content hash is better provenance anyway,
// because it is reproducible.
type Manifest struct {
	SchemaVersion    string        `json:"schema_version"`
	GeneratorVersion string        `json:"generator_version"`
	Note             string        `json:"note"`
	Scenarios        []Entry       `json:"scenarios"`
	Expectations     []Expectation `json:"expectations"`
	ContentHash      string        `json:"content_hash"`
}

// Entry describes one generated scenario file.
type Entry struct {
	ScenarioID  string         `json:"scenario_id"`
	Description string         `json:"description"`
	File        string         `json:"file"`
	Envelopes   int            `json:"envelopes"`
	Changes     int            `json:"changes"`
	Tables      map[string]int `json:"tables_before,omitempty"`

	// TablesAfter is present only where a relation's final size is NOT explained
	// by the events the stream carried — the DDL blind spot. Absent everywhere
	// else, because deriving it from the stream would make the fixture assert
	// what the code computes.
	TablesAfter map[string]int `json:"tables_after,omitempty"`
	Hash        string         `json:"hash"`
}

const (
	ManifestSchemaVersion = "1"
	GeneratorVersion      = "corpus/1"

	// ManifestNote appears in the artifact so nobody reads a green corpus run
	// as a passing detector.
	ManifestNote = "Expectations are recorded and not yet evaluated. " +
		"Discriminators arrive with M2; until then a successful run means every " +
		"scenario generated, validated and replayed, not that any outcome was met."
)

// hashOf is the content hash used for both a file and the manifest.
func hashOf(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// Validate checks the corpus is internally coherent before it is written.
// A corpus that cannot describe itself is not going to describe a detector.
func Validate(scenarios []Scenario) error {
	if len(scenarios) == 0 {
		return fmt.Errorf("corpus is empty; a run over nothing is not a run")
	}

	seen := map[string]struct{}{}
	var malicious, benign int
	for _, s := range scenarios {
		if s.ID == "" {
			return fmt.Errorf("a scenario has no id; expectations key on it")
		}
		if _, dup := seen[s.ID]; dup {
			return fmt.Errorf("duplicate scenario id %q; expectations would be ambiguous", s.ID)
		}
		seen[s.ID] = struct{}{}

		if s.Expect.ScenarioID != s.ID {
			return fmt.Errorf("scenario %q carries an expectation labelled %q", s.ID, s.Expect.ScenarioID)
		}
		if s.Expect.Rationale == "" {
			return fmt.Errorf("scenario %q has no rationale; an unexplained expectation cannot be reviewed", s.ID)
		}
		if len(s.Expect.Exercises) == 0 {
			return fmt.Errorf("scenario %q names no discriminator; a fixture that tests nothing in particular tests nothing", s.ID)
		}
		if s.Build == nil {
			return fmt.Errorf("scenario %q has no builder", s.ID)
		}

		// A scenario cannot claim to exercise the boundary without a baseline
		// to locate the onset against. Without this rule the claim is free, and
		// a measurement of the product's central promise stays vacuous while
		// looking covered.
		if claims(s.Expect.Exercises, "boundary") {
			if s.Expect.Onset == nil {
				return fmt.Errorf("scenario %q claims to exercise the boundary but declares no onset; "+
					"with no ordinary traffic before the attack, boundary error is zero for any estimator that answers 'the first destructive transaction'", s.ID)
			}
			if s.Expect.Onset.BaselineTransactions <= 0 {
				return fmt.Errorf("scenario %q declares an onset with no baseline transactions; there is nothing to locate the onset against", s.ID)
			}
			if s.Expect.Onset.CommitTime == "" {
				return fmt.Errorf("scenario %q declares an onset with no commit time", s.ID)
			}
		}

		switch s.Kind {
		case KindMalicious:
			malicious++
		case KindBenign:
			benign++
		default:
			return fmt.Errorf("scenario %q has kind %q", s.ID, s.Kind)
		}
	}

	// The discipline that makes the corpus mean anything: a benign set with no
	// malicious set beside it measures nothing at all.
	if malicious == 0 || benign == 0 {
		return fmt.Errorf("corpus has %d malicious and %d benign scenarios; both halves are required", malicious, benign)
	}
	return nil
}

func claims(exercises []string, name string) bool {
	for _, e := range exercises {
		if e == name {
			return true
		}
	}
	return false
}

// sortedIDs returns scenario ids in a stable order.
func sortedIDs(scenarios []Scenario) []string {
	ids := make([]string, len(scenarios))
	for i, s := range scenarios {
		ids[i] = s.ID
	}
	sort.Strings(ids)
	return ids
}
