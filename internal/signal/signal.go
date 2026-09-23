// Package signal translates a Quell finding into the shape Elastio's platform
// consumes.
//
// Their architecture (SAD 5.3) has detectors emit weighted signals and a scoring
// layer combine them into incidents. We emit a finding directly, because with one
// detector there is nothing to combine — the arithmetic of a composite over a
// single signal is the signal. This package is the seam between the two, and it
// exists now rather than later because a contract is cheap to define and
// expensive to retrofit once anything consumes the other shape.
//
// It is a translation and nothing more. No score, no decay, no threshold, no
// incident: those are the layer this feeds, and building them here would be
// building their product rather than handing them ours.
package signal

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// DetectorID named the detector a signal came from, as a constant, while Quell
// shipped one detector.
//
// That made "detectors are independent" a claim nothing could check: every
// signal named the same origin whatever produced it, so the platform had no way
// to correlate two detectors on one relation because it never saw two. The id
// now travels on the finding. Kept as the deletion detector's name so existing
// consumers keep resolving.
const DetectorID = rules.DetectorBulkDeletion

// Signal is one detector's weighted observation about one correlation key.
//
// Field names follow SAD 5.3 so the platform can consume this without a mapping
// layer of its own.
type Signal struct {
	DetectorID string `json:"detector_id"`

	// Severity uses the platform's ladder, not ours. Ours has three values and
	// theirs has five; the two we never emit are the two a single-capability
	// detector has no honest basis for.
	Severity string `json:"severity"`

	// Confidence is how much of the destruction we could actually judge. It is
	// not a model's belief, because there is no model.
	//
	// Where a declared limit decided the window it is 1: the customer supplied
	// the number and nothing was estimated. Otherwise it is the share of
	// destroyed relations whose size was known — which is exactly what a
	// proportion rests on, so a proportion computed over half the relations
	// arrives saying so rather than arriving as a bare number.
	Confidence float64 `json:"confidence"`

	// CorrelationKey groups signals the platform should score together.
	//
	// SAD 8.5 keys on account and database where attribution resolved, and on
	// database and relation otherwise. Attribution never resolves here — the
	// actor is not in the replication stream and we do not guess — so this is
	// always the second form, widened to the relation SET because our unit is a
	// window that can span several.
	CorrelationKey string `json:"correlation_key"`

	// CommitTime is the source's own commit time for the first destructive
	// transaction, never a processing timestamp. A signal that carried the time
	// we noticed would make detection latency unmeasurable, which is SAD QG-3.
	CommitTime string `json:"commit_time,omitempty"`

	// EventRef points back at the finding, which points at the ledger. It is
	// derived from the evidence, so replaying the same window produces the same
	// reference.
	EventRef string `json:"event_ref"`

	// Evidence is the discriminators, carried whole.
	//
	// A composite score flattens these into one number, and the three states a
	// check distinguishes — it matched, it did not match, it could not run —
	// collapse into the same weight. Passing them through means the platform can
	// still tell "we checked and it was not a reload" from "we could not check".
	Evidence []rules.Check `json:"evidence"`

	// WindowClosedBy is the rule that bounded the window the finding was
	// judged over. A declared ceiling is rows per window; a signal carrying
	// the number without the window hands the platform a quantity with no
	// unit. It was on the finding and dropped here.
	WindowClosedBy string `json:"window_closed_by,omitempty"`

	// Coverage is the record's own hole, on a coverage-gap signal: slot,
	// reason, when it was observed, the last position Quell's ledger holds,
	// and the server's confirmed position beside it. Explicit rather than in
	// commit_time, because a gap has no commit.
	Coverage *rules.Coverage `json:"coverage,omitempty"`

	Explanation string `json:"explanation"`
}

// FromFinding translates a finding, or reports that this verdict says nothing a
// scoring layer should weigh.
//
// Emitted for a finding, and for an undecidable verdict at the platform's lowest
// weight: "destruction happened and we could not judge its scale" is not silence,
// and on a monitor the difference between those two is the whole product. The
// remaining verdicts — nothing destroyed, explained by a discriminator, below the
// reporting threshold — are silence, and silence is not a signal.
func FromFinding(f rules.Finding) (Signal, bool) {
	sev, ok := severity(f)
	if !ok {
		return Signal{}, false
	}
	// From the finding, not from a constant. A signal that names its producer
	// only because there is one producer is not evidence that there could be
	// two -- and correlating two detectors on one relation is the whole reason
	// the platform wants this field.
	detector := f.Detector
	if detector == "" {
		detector = DetectorID
	}
	s := Signal{
		DetectorID:     detector,
		Severity:       sev,
		Confidence:     confidence(f),
		CorrelationKey: correlationKey(f),
		EventRef:       f.FindingID,
		Evidence:       f.Checks,
		Explanation:    f.Explanation,
		WindowClosedBy: f.WindowClosedBy,
		Coverage:       f.Coverage,
	}
	if f.Observed != nil && f.Observed.FirstDestructive != nil {
		s.CommitTime = f.Observed.FirstDestructive.CommitTime
	}
	return s, true
}

// severity maps our ladder onto theirs.
//
// We never emit LOW or CRITICAL. CRITICAL because one capability cannot justify
// the top of a five-rung ladder shared with detectors we do not have, and LOW
// because nothing we produce sits between "could not judge" and "a discriminator
// matched only partially".
func severity(f rules.Finding) (string, bool) {
	switch {
	case f.Verdict == rules.VerdictFinding && f.Severity == rules.SeverityHigh:
		return "HIGH", true
	case f.Verdict == rules.VerdictFinding:
		return "MEDIUM", true
	case f.Verdict == rules.VerdictUndecidable:
		return "INFO", true
	default:
		return "", false
	}
}

// confidence is the share of the destruction we could judge. See Signal.
func confidence(f rules.Finding) float64 {
	// A coverage gap is observed, not estimated: the server said the slot is
	// lost or gone, and nothing about that is a proportion.
	if f.Detector == rules.DetectorCoverageGap {
		return 1
	}
	for _, c := range f.Checks {
		if c.Raises {
			// A declared limit needs no denominator: the customer supplied the
			// number, so nothing here is an estimate.
			return 1
		}
	}
	if !f.ProportionKnown {
		return 0
	}
	// No detector-type shortcut. It returned 1 for every overwrite finding,
	// which overstated a window where one relation was confirmed and another
	// was unreadable. The overwrite detector carries real coverage now -- how
	// much of what it judged it could decide -- so the generic path is right
	// for both.
	return f.ProportionCoverage
}

// correlationKey is source and relation set. See Signal.
func correlationKey(f rules.Finding) string {
	if len(f.Relations) == 0 {
		return f.SourceID
	}
	rels := append([]string(nil), f.Relations...)
	sort.Strings(rels)
	return f.SourceID + "/" + strings.Join(rels, ",")
}

// Write puts s at path, or removes whatever is there when s is nil. Absence is
// the signal: a consumer polling a fixed path reads a file as current, so a
// stale one from a previous run cannot be told from this run's alert and has
// to go. A path that never held one is not an error. A file, never stdout --
// the report owns stdout, and two documents on one stream is a parse error
// waiting for whoever consumes this.
func Write(path string, s *Signal) error {
	if s == nil {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("clearing stale signal at %s: %w", path, err)
		}
		return nil
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding signal: %w", err)
	}
	b = append(b, '\n')
	if err := os.WriteFile(path, b, 0o644); err != nil {
		return fmt.Errorf("writing signal to %s: %w", path, err)
	}
	return nil
}
