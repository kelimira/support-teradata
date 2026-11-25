package window

import (
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// Explained re-judges a window that produced a deletion finding together with
// the activity that followed it, and reports whether that activity accounts
// for the destruction.
//
// Only one outcome counts: the combined run is SUPPRESSED, meaning every
// destroyed relation was repopulated, row for row, by identity. Anything
// weaker leaves the finding standing. In particular a combined run that falls
// below the threshold does not explain anything: padding a window with later
// traffic must never be a way to dilute a finding out of existence, and
// refill is measured by which rows came back, not by how many arrived.
//
// The returned finding is the combined run's, and is what a reader is shown
// as the reason the original no longer stands.
func Explained(original judge.Window, later []evidence.Envelope) (rules.Finding, bool) {
	if len(later) == 0 {
		return rules.Finding{}, false
	}
	combined := original
	combined.Envelopes = make([]evidence.Envelope, 0, len(original.Envelopes)+len(later))
	combined.Envelopes = append(combined.Envelopes, original.Envelopes...)
	combined.Envelopes = append(combined.Envelopes, later...)

	for _, f := range judge.Findings(combined) {
		// Later activity explains a finding only by refilling it. A learned
		// profile can also suppress the combined window, but that is not
		// something that happened later, and must not resolve a finding as if
		// it were.
		if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictSuppressed && refilled(f) {
			return f, true
		}
	}
	return rules.Finding{}, false
}

func refilled(f rules.Finding) bool {
	for _, c := range f.Checks {
		if c.Name == rules.CheckRefill && c.Suppresses {
			return true
		}
	}
	return false
}
