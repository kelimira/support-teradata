// Package rules turns a feature set into a finding, or into a recorded reason
// for not producing one.
//
// The design calls this a **recorder with a discriminator, not a detector**.
// Every bulk deletion produces a record; only some produce a finding. That
// distinction is load-bearing rather than stylistic: the recovery boundary has
// to exist whether or not detection fires, because the boundary is what the
// recovery side actually consumes.
//
// Two discriminators ship, per the design's own YAGNI call — proportion and
// delete-then-refill — with the other three deferred until the corpus shows they
// are needed. Adding one is a function and a Check, not a plugin registry.
//
// Every discriminator records its outcome on the finding even when it does not
// suppress, and especially when it could not run. A discriminator that silently
// suppressed would make a missing finding indistinguishable from a finding that
// was never generated, which is the failure this package is shaped to avoid.
package rules

import (
	"fmt"
	"sort"

	"github.com/kelimira/quell/internal/features"
)

// Severity is deliberately coarse. A finer scale invites tuning that the corpus
// cannot justify.
type Severity string

const (
	SeverityHigh   Severity = "high"
	SeverityMedium Severity = "medium"
	SeverityNone   Severity = "none"
)

// Verdict is what the rule stage concluded.
type Verdict string

const (
	// VerdictFinding: destruction to report.
	VerdictFinding Verdict = "finding"

	// VerdictSuppressed: destruction observed, and a discriminator explained it.
	// The record still exists — this is not "nothing happened".
	VerdictSuppressed Verdict = "suppressed"

	// VerdictBelowThreshold: destruction observed, too small to report.
	VerdictBelowThreshold Verdict = "below_threshold"

	// VerdictNoDestruction: nothing was destroyed.
	VerdictNoDestruction Verdict = "no_destruction"

	// VerdictUndecidable: destruction observed, but the signal the decision needs
	// was not available. Distinct from "below threshold" — one is a measurement,
	// the other is the absence of one, and collapsing them would let a missing
	// table size read as a small deletion.
	VerdictUndecidable Verdict = "undecidable"
)

// Check is one discriminator's outcome, recorded whether or not it fired.
type Check struct {
	Name string `json:"name"`

	// Applied is false when the discriminator could not run at all. Reason then
	// says why. A check that could not run is not a check that passed.
	Applied bool   `json:"applied"`
	Reason  string `json:"reason,omitempty"`

	// Suppresses is true when this discriminator explains the destruction.
	Suppresses bool   `json:"suppresses"`
	Detail     string `json:"detail,omitempty"`
}

// Finding is the versioned output of the rule stage.
type Finding struct {
	Verdict  Verdict  `json:"verdict"`
	Severity Severity `json:"severity"`

	// The evidence, carried whether or not a finding was produced, because the
	// recovery boundary is consumed independently of detection.
	Relations       []string `json:"relations"`
	RowsDestroyed   int      `json:"rows_destroyed"`
	Proportion      float64  `json:"proportion"`
	ProportionKnown bool     `json:"proportion_known"`

	// Checks is every discriminator that was considered. Named
	// benign_patterns_checked in the design: the point is that a suppressed
	// finding explains itself.
	Checks []Check `json:"benign_patterns_checked"`

	// Explanation is one human sentence. Not a template over the checks — a
	// reader should not have to reconstruct the reasoning from a list.
	Explanation string `json:"explanation"`
}

// SuppressedBy returns the discriminators that explained the destruction.
func (f Finding) SuppressedBy() []string {
	var out []string
	for _, c := range f.Checks {
		if c.Suppresses {
			out = append(out, c.Name)
		}
	}
	sort.Strings(out)
	return out
}

// Config holds the one tunable value.
//
// ProportionThreshold is FITTED TO THE AUTHORED CORPUS and that is a real
// limitation rather than a caveat. Measured across the 23 scenarios, benign
// proportion reaches 0.573 (ben-07-purge-uuid-key, an ordinary nightly purge on
// a UUID-keyed table) while the next malicious scenario above it is at 0.880. The
// default sits in that gap.
//
// The gap is a property of the corpus, not of databases. A real benign purge that
// removes 70% of a table exists and would fire. The threshold is therefore a
// starting value to be re-fitted against captured traffic from a design partner,
// not a constant anyone should defend.
type Config struct {
	ProportionThreshold float64
}

// DefaultConfig is the fitted starting point. See Config.
func DefaultConfig() Config {
	return Config{ProportionThreshold: 0.60}
}

// Evaluate applies the discriminators to one window's features.
func Evaluate(f features.Set, cfg Config) Finding {
	out := Finding{
		Relations:       f.Relations,
		RowsDestroyed:   f.Deletes + f.Truncates,
		Proportion:      f.Proportion,
		ProportionKnown: f.ProportionKnown,
		Severity:        SeverityNone,
	}

	if f.Deletes == 0 && f.Truncates == 0 {
		out.Verdict = VerdictNoDestruction
		out.Explanation = "nothing was destroyed in this window"
		return out
	}

	// Discriminators run and record FIRST, before any threshold, so that a
	// suppressed finding carries the same explanation whatever its size.
	out.Checks = []Check{refillCheck(f), quantisationNote(f)}

	if suppressors := out.SuppressedBy(); len(suppressors) > 0 {
		out.Verdict = VerdictSuppressed
		out.Explanation = fmt.Sprintf("%d rows removed from %d relation(s), explained by %v",
			out.RowsDestroyed, len(f.Relations), suppressors)
		return out
	}

	// Proportion is the primary signal, and it is the one a stream cannot supply
	// on its own — it needs a table size, which is a catalog read. Measured on
	// twenty captures of real traffic: not computable on any of them without
	// enrichment. So its absence is a first-class outcome, never a zero.
	if !f.ProportionKnown {
		out.Verdict = VerdictUndecidable
		out.Explanation = fmt.Sprintf("%d rows removed from %d relation(s), but %.0f%% of the destroyed relations had no known size, so the proportion of each table removed is unknown",
			out.RowsDestroyed, len(f.Relations), (1-f.ProportionCoverage)*100)
		return out
	}

	if f.Proportion < cfg.ProportionThreshold {
		out.Verdict = VerdictBelowThreshold
		out.Explanation = fmt.Sprintf("%d rows removed, at most %.1f%% of any one relation, below the %.0f%% reporting threshold",
			out.RowsDestroyed, f.Proportion*100, cfg.ProportionThreshold*100)
		return out
	}

	out.Verdict = VerdictFinding
	out.Severity = SeverityHigh
	out.Explanation = fmt.Sprintf("%d rows removed, up to %.1f%% of a single relation, with no benign pattern accounting for it",
		out.RowsDestroyed, f.Proportion*100)
	return out
}

// refillCheck is the delete-then-refill discriminator: an ETL reload removes and
// replaces, destruction only removes.
//
// Two shapes, both real and both required. A truncate-and-reload carries no row
// count for the removed side, so no ratio can be formed and RefillAfterTruncate
// is the only available signal. A delete-and-reload does carry one.
func refillCheck(f features.Set) Check {
	c := Check{Name: "delete-then-refill", Applied: true}

	switch {
	case f.RefillAfterTruncate:
		c.Suppresses = true
		c.Detail = "every truncated relation was repopulated, which is a reload rather than a removal"
	case f.Deletes == 0:
		// Truncate-only with no refill: the ratio cannot be formed, and saying so
		// is not the same as saying the ratio was low.
		c.Applied = false
		c.Reason = "nothing was deleted, so no refill ratio exists; only the truncate path applies"
	case f.RefillRatio >= 0.9:
		c.Suppresses = true
		c.Detail = fmt.Sprintf("removed rows were replaced at a ratio of %.2f, which is a reload", f.RefillRatio)
	default:
		c.Detail = fmt.Sprintf("removed rows were replaced at a ratio of %.2f, too low to account for the removal", f.RefillRatio)
	}
	return c
}

// quantisationNote records batch quantisation WITHOUT suppressing on it.
//
// This is deliberate and it is the finding from issue #47. Quantisation is a
// property of a JOB, and nothing in the pipeline identifies a job within a
// stream: measured, the same batched purge reports modal_share 1.000 alone and
// 0.476 with ordinary concurrent deletes beside it, because the mode stops
// describing the job and starts describing the background. A discriminator that
// suppressed on it would suppress on whatever traffic happened to dominate the
// window.
//
// It is recorded rather than dropped because the value is real evidence for a
// human reading the finding, and because the moment a grouping stage exists this
// becomes a discriminator by deleting one line.
func quantisationNote(f features.Set) Check {
	c := Check{Name: "batch-quantisation", Applied: false,
		Reason: "recorded, not applied: quantisation describes a job, and this window is not known to be one job (#47)"}
	if f.DistinctSizes > 0 {
		c.Detail = fmt.Sprintf("modal transaction size %d, %.0f%% of destructive transactions at that size, %d distinct sizes",
			f.ModalSize, f.ModalShare*100, f.DistinctSizes)
	}
	return c
}
