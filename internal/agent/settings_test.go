package agent_test

import (
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

func intp(n int) *int    { return &n }
func boolp(b bool) *bool { return &b }
func deployed() agent.Deployed {
	return agent.Deployed{Policy: window.DefaultPolicy(), Observe: time.Minute, ContentAnalysis: true}
}

// Nothing set is the deployment, exactly, and says so in the report.
func TestNoSettingsIsTheDeployment(t *testing.T) {
	for _, s := range []*protocol.AgentSettings{nil, {Revision: 4}} {
		e := agent.ApplySettings(deployed(), s)
		if e.Policy != window.DefaultPolicy() || e.Observe != time.Minute || !e.ContentAnalysis {
			t.Errorf("%+v: in force %+v, want the deployment", s, e)
		}
		a := e.Applied
		if a.WindowIdleSeconds != 60 || a.WindowMaxSpanSeconds != 900 || a.ReviewMinutes != 60 ||
			a.SizeSampleSeconds != 60 || !a.ContentAnalysis || !a.ContentAnalysisAvailable || len(a.Refused) != 0 {
			t.Errorf("%+v: reported %+v", s, a)
		}
	}
	if got := agent.ApplySettings(deployed(), &protocol.AgentSettings{Revision: 4}).Applied.Revision; got != 4 {
		t.Errorf("revision reported %d, want 4: the server reads it to say the change is applied", got)
	}
}

func TestSettingsWithinTheirBoundsApply(t *testing.T) {
	e := agent.ApplySettings(deployed(), &protocol.AgentSettings{
		Revision: 2, WindowIdleSeconds: intp(10), WindowMaxSpanSeconds: intp(3600),
		ReviewMinutes: intp(30), SizeSampleSeconds: intp(3600), ContentAnalysis: boolp(false),
	})
	if e.Policy.Idle != 10*time.Second || e.Policy.MaxSpan != time.Hour || e.Policy.Review != 30*time.Minute ||
		e.Observe != time.Hour || e.ContentAnalysis {
		t.Errorf("in force %+v", e)
	}
	if len(e.Applied.Refused) != 0 {
		t.Errorf("refused %+v, all were at their bounds", e.Applied.Refused)
	}
	// What a setting cannot reach is untouched: the limits that keep a
	// window's memory bounded are not settings.
	if e.Policy.MaxBytes != window.DefaultPolicy().MaxBytes || e.Policy.MaxTransactions != window.DefaultPolicy().MaxTransactions {
		t.Errorf("a memory bound moved: %+v", e.Policy)
	}
}

// One past each bound, either side, is refused, reported with the setting's
// name, and the deployed value stays in force.
func TestASettingOutsideItsBoundsIsRefusedAndTheDeploymentStays(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    protocol.AgentSettings
	}{
		{"window_idle_seconds", protocol.AgentSettings{WindowIdleSeconds: intp(9)}},
		{"window_idle_seconds", protocol.AgentSettings{WindowIdleSeconds: intp(3601)}},
		{"window_max_span_seconds", protocol.AgentSettings{WindowMaxSpanSeconds: intp(59)}},
		{"window_max_span_seconds", protocol.AgentSettings{WindowMaxSpanSeconds: intp(3601)}},
		{"review_minutes", protocol.AgentSettings{ReviewMinutes: intp(29)}},
		{"review_minutes", protocol.AgentSettings{ReviewMinutes: intp(1441)}},
		{"size_sample_seconds", protocol.AgentSettings{SizeSampleSeconds: intp(29)}},
		{"size_sample_seconds", protocol.AgentSettings{SizeSampleSeconds: intp(3601)}},
		{"window_idle_seconds", protocol.AgentSettings{WindowIdleSeconds: intp(-1)}},
	} {
		e := agent.ApplySettings(deployed(), &tc.s)
		if e.Policy != window.DefaultPolicy() || e.Observe != time.Minute {
			t.Errorf("%s %+v: in force %+v, want the deployment", tc.name, tc.s, e)
		}
		if len(e.Applied.Refused) != 1 || e.Applied.Refused[0].Setting != tc.name ||
			!strings.Contains(e.Applied.Refused[0].Reason, "outside") {
			t.Errorf("%s: refused %+v", tc.name, e.Applied.Refused)
		}
	}
}

// A window cannot be shorter than the quiet that closes it, and whichever of
// the two the server set is the one refused.
func TestTheLongestWindowIsNeverShorterThanTheIdlePeriod(t *testing.T) {
	// Longest window set below the deployed idle period.
	e := agent.ApplySettings(deployed(), &protocol.AgentSettings{WindowMaxSpanSeconds: intp(60), WindowIdleSeconds: intp(120)})
	if e.Policy.MaxSpan != 15*time.Minute || e.Policy.Idle != 2*time.Minute {
		t.Errorf("in force idle %s, longest %s; want the idle period applied and the longest window refused",
			e.Policy.Idle, e.Policy.MaxSpan)
	}
	if len(e.Applied.Refused) != 1 || e.Applied.Refused[0].Setting != "window_max_span_seconds" {
		t.Errorf("refused %+v", e.Applied.Refused)
	}

	// Idle period set above the deployed longest window, which is unset.
	e = agent.ApplySettings(deployed(), &protocol.AgentSettings{WindowIdleSeconds: intp(1200)})
	if e.Policy.Idle != time.Minute {
		t.Errorf("idle %s in force above a 15m longest window", e.Policy.Idle)
	}
	if len(e.Applied.Refused) != 1 || e.Applied.Refused[0].Setting != "window_idle_seconds" {
		t.Errorf("refused %+v", e.Applied.Refused)
	}

	// Both set, consistently: both apply.
	e = agent.ApplySettings(deployed(), &protocol.AgentSettings{WindowIdleSeconds: intp(1200), WindowMaxSpanSeconds: intp(1800)})
	if e.Policy.Idle != 20*time.Minute || e.Policy.MaxSpan != 30*time.Minute || len(e.Applied.Refused) != 0 {
		t.Errorf("in force %+v, refused %+v", e.Policy, e.Applied.Refused)
	}
}

// The deployment is the ceiling: content analysis can be turned off from the
// server, and never on.
func TestContentAnalysisCanBeTurnedOffAndNeverOn(t *testing.T) {
	on := deployed()
	off := deployed()
	off.ContentAnalysis = false

	for _, tc := range []struct {
		d        agent.Deployed
		set      *bool
		want     bool
		refusals int
	}{
		{on, nil, true, 0},
		{on, boolp(false), false, 0},
		{on, boolp(true), true, 0},
		{off, nil, false, 0},
		{off, boolp(false), false, 0},
		{off, boolp(true), false, 1}, // the one that would widen what the agent holds
	} {
		e := agent.ApplySettings(tc.d, &protocol.AgentSettings{ContentAnalysis: tc.set})
		if e.ContentAnalysis != tc.want || e.Applied.ContentAnalysis != tc.want {
			t.Errorf("deployed %v, set %v: content analysis %v, want %v", tc.d.ContentAnalysis, tc.set, e.ContentAnalysis, tc.want)
		}
		if e.Applied.ContentAnalysisAvailable != tc.d.ContentAnalysis {
			t.Errorf("available reported %v, deployed %v", e.Applied.ContentAnalysisAvailable, tc.d.ContentAnalysis)
		}
		if len(e.Applied.Refused) != tc.refusals {
			t.Errorf("deployed %v, set %v: refused %+v", tc.d.ContentAnalysis, tc.set, e.Applied.Refused)
		}
	}
}

// A value large enough to wrap time.Duration is refused, not wrapped back
// into range. 2^55+60 seconds is 60 s modulo 2^64 nanoseconds: multiplied
// first, it would pass as an ordinary minute.
func TestAValueThatWouldWrapIsRefused(t *testing.T) {
	huge := 1<<55 + 60
	e := agent.ApplySettings(deployed(), &protocol.AgentSettings{WindowIdleSeconds: &huge, SizeSampleSeconds: &huge})
	if e.Policy.Idle != time.Minute || e.Observe != time.Minute {
		t.Errorf("in force idle %s, sampling %s; want the deployment", e.Policy.Idle, e.Observe)
	}
	if len(e.Applied.Refused) != 2 {
		t.Errorf("refused %+v; want both", e.Applied.Refused)
	}
}
