package agent

import (
	"fmt"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// Settings an admin changes in Elastio arrive on the agent's own outbound
// calls: the register reply and every heartbeat reply. Nothing connects in.
//
// The deployment is the ceiling. Every setting here only tunes how the agent
// judges what it already reads; none can widen what it reads or where it
// sends it. Credentials, slot, publication, server URL and task size are not
// settings at all, and content analysis -- the one place the agent holds row
// contents -- can be turned off from here but never on, because turning it on
// is the customer's decision and is made in their deployment.
//
// The agent is the authority on the bounds. The server checks the same ones
// so the UI can say no early, but a value the agent refuses is refused here
// whatever the server let through, and reported in the next heartbeat with
// the reason, while the deployed value stays in force.

// Bounds on each setting. The contract is api/agent/openapi.yaml, AgentSettings.
const (
	minIdle, maxIdle             = 10 * time.Second, time.Hour
	minMaxSpan, maxMaxSpan       = time.Minute, time.Hour
	minReview, maxReview         = 30 * time.Minute, 24 * time.Hour
	minSizeSample, maxSizeSample = 30 * time.Second, time.Hour
)

// Deployed is what the agent was started with: the values a setting the
// server leaves unset falls back to.
type Deployed struct {
	Policy  window.Policy
	Observe time.Duration
	// ContentAnalysis is whether the agent was deployed with the encryption
	// detector. A setting can turn it off; nothing can turn it on.
	ContentAnalysis bool
}

// Effective is what the agent runs with once the server's settings are
// applied, and the report of it for the heartbeat.
type Effective struct {
	Policy          window.Policy
	Observe         time.Duration
	ContentAnalysis bool
	Applied         protocol.AppliedSettings
}

// ApplySettings applies s over d. A nil s, or a nil field, is the deployed
// value. A value outside its bounds is refused and the deployed one kept.
func ApplySettings(d Deployed, s *protocol.AgentSettings) Effective {
	if s == nil {
		s = &protocol.AgentSettings{}
	}
	var refused []protocol.SettingRefusal
	refuse := func(setting, format string, args ...any) {
		refused = append(refused, protocol.SettingRefusal{Setting: setting, Reason: fmt.Sprintf(format, args...)})
	}
	within := func(setting string, v *int, unit time.Duration, lo, hi time.Duration) (time.Duration, bool) {
		if v == nil {
			return 0, false
		}
		// Compared in the setting's own unit, before any multiplication: a
		// value large enough to wrap time.Duration would otherwise come back
		// inside the bounds. The server checks first, but this check stands
		// on its own.
		if int64(*v) < int64(lo/unit) || int64(*v) > int64(hi/unit) {
			refuse(setting, "%d is outside %s to %s", *v, span(lo, unit), span(hi, unit))
			return 0, false
		}
		return time.Duration(*v) * unit, true
	}

	p := d.Policy
	idle, idleSet := within("window_idle_seconds", s.WindowIdleSeconds, time.Second, minIdle, maxIdle)
	if idleSet {
		p.Idle = idle
	}
	maxSpan, spanSet := within("window_max_span_seconds", s.WindowMaxSpanSeconds, time.Second, minMaxSpan, maxMaxSpan)
	if spanSet {
		p.MaxSpan = maxSpan
	}
	// A window cannot be shorter than the quiet that closes it. Whichever of
	// the two the server set is the one refused; the deployed pair is
	// consistent by construction.
	if p.MaxSpan < p.Idle && spanSet {
		refuse("window_max_span_seconds", "%s is shorter than the idle period in force, %s",
			p.MaxSpan, p.Idle)
		p.MaxSpan = d.Policy.MaxSpan
	}
	if p.MaxSpan < p.Idle && idleSet {
		refuse("window_idle_seconds", "%s is longer than the longest window in force, %s",
			p.Idle, p.MaxSpan)
		p.Idle = d.Policy.Idle
	}
	if review, ok := within("review_minutes", s.ReviewMinutes, time.Minute, minReview, maxReview); ok {
		p.Review = review
	}

	observe := d.Observe
	if v, ok := within("size_sample_seconds", s.SizeSampleSeconds, time.Second, minSizeSample, maxSizeSample); ok {
		observe = v
	}

	content := d.ContentAnalysis
	if s.ContentAnalysis != nil {
		switch {
		case !*s.ContentAnalysis:
			content = false
		case !d.ContentAnalysis:
			refuse("content_analysis", "this agent was deployed without the encryption detector; "+
				"it can only be turned on in the deployment")
		}
	}

	return Effective{
		Policy: p, Observe: observe, ContentAnalysis: content,
		Applied: protocol.AppliedSettings{
			Revision:                 s.Revision,
			WindowIdleSeconds:        int(p.Idle / time.Second),
			WindowMaxSpanSeconds:     int(p.MaxSpan / time.Second),
			ReviewMinutes:            int(p.Review / time.Minute),
			SizeSampleSeconds:        int(observe / time.Second),
			ContentAnalysis:          content,
			ContentAnalysisAvailable: d.ContentAnalysis,
			Refused:                  refused,
		},
	}
}

// span renders a bound in the setting's own unit, so a refusal reads in the
// numbers the admin typed.
func span(d, unit time.Duration) string {
	return fmt.Sprint(int64(d / unit))
}

// describe is one log line for the settings in force.
func (e Effective) describe() string {
	ca := "off"
	if e.ContentAnalysis {
		ca = "on"
	}
	out := fmt.Sprintf("revision %d: windows close after %s quiet or %s open, findings reviewed for %s, "+
		"sizes sampled every %s, content analysis %s",
		e.Applied.Revision, e.Policy.Idle, e.Policy.MaxSpan, e.Policy.Review, e.Observe, ca)
	for _, r := range e.Applied.Refused {
		out += fmt.Sprintf("; refused %s: %s", r.Setting, r.Reason)
	}
	return out
}
