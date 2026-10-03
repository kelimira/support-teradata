package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// What the heartbeat says about a live stream, and when the agent gives up on
// it, for each way a stream can be heard from or not (#21).
func TestStreamStatusAndTheReconnectDecision(t *testing.T) {
	iv := DefaultIntervals()
	opened := time.Date(2026, 10, 1, 17, 38, 4, 0, time.UTC)
	cases := []struct {
		name      string
		heard     time.Time
		now       time.Time
		status    string
		detail    string // a fragment the detail must hold
		reconnect bool
	}{
		// NEGATIVE: a stream just opened has heard nothing, and that is not
		// yet anything.
		{name: "just opened", now: opened.Add(5 * time.Second), status: protocol.StatusStreaming},
		{name: "never heard, inside Keepalive", now: opened.Add(time.Minute), status: protocol.StatusStreaming},
		// POSITIVE: 2026-10-01. The walsender said nothing after
		// START_REPLICATION and the agent reported streaming for 2h41m.
		{name: "never heard, past Keepalive", now: opened.Add(61 * time.Second), status: protocol.StatusDegraded,
			detail: "since the stream opened 1m1s ago"},
		{name: "never heard, past twice Keepalive", now: opened.Add(121 * time.Second), status: protocol.StatusDegraded,
			detail: "since the stream opened 2m1s ago", reconnect: true},
		{name: "never heard, 2h41m", now: opened.Add(2*time.Hour + 41*time.Minute), status: protocol.StatusDegraded,
			detail: "since the stream opened 2h41m0s ago", reconnect: true},
		// NEGATIVE: keepalives every ten seconds on an idle database, long
		// after the stream opened.
		{name: "healthy keepalives", heard: opened.Add(3 * time.Hour), now: opened.Add(3*time.Hour + 10*time.Second), status: protocol.StatusStreaming},
		// NEGATIVE: data flowing.
		{name: "data flowing", heard: opened.Add(time.Hour), now: opened.Add(time.Hour), status: protocol.StatusStreaming},
		// POSITIVE: heard, then silent.
		{name: "heard then silent past Keepalive", heard: opened.Add(time.Hour), now: opened.Add(time.Hour + 90*time.Second),
			status: protocol.StatusDegraded, detail: "nothing heard from the server for 1m30s"},
		{name: "heard then silent past twice Keepalive", heard: opened.Add(time.Hour), now: opened.Add(time.Hour + 121*time.Second),
			status: protocol.StatusDegraded, detail: "nothing heard from the server for 2m1s", reconnect: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, detail := streamStatus(opened, c.heard, c.now, iv)
			if status != c.status {
				t.Errorf("status %q, want %q", status, c.status)
			}
			if c.detail == "" && detail != "" {
				t.Errorf("detail %q, want none", detail)
			}
			if c.detail != "" && !strings.Contains(detail, c.detail) {
				t.Errorf("detail %q, want it to say %q", detail, c.detail)
			}
			if got := silence(opened, c.heard, c.now) > iv.reconnectAfter(); got != c.reconnect {
				t.Errorf("reconnect %v, want %v", got, c.reconnect)
			}
		})
	}
}

// The thresholds are Keepalive and twice it, and a healthy stream on the
// default intervals never comes near either: it is asked for a reply at most
// one and a half status intervals apart.
func TestTheSilenceThresholdsDeriveFromKeepalive(t *testing.T) {
	iv := DefaultIntervals()
	if iv.reconnectAfter() != 2*iv.Keepalive {
		t.Fatalf("reconnect after %s, want twice Keepalive (%s)", iv.reconnectAfter(), iv.Keepalive)
	}
	iv.Keepalive = 3 * time.Second
	if iv.reconnectAfter() != 6*time.Second {
		t.Fatalf("reconnect after %s with a Keepalive of 3s, want 6s", iv.reconnectAfter())
	}
	longestHealthy := 15 * time.Second // replication.DefaultStatusInterval * 3 / 2
	if DefaultIntervals().Keepalive < 4*longestHealthy {
		t.Fatalf("Keepalive %s leaves less than four reply intervals of %s", DefaultIntervals().Keepalive, longestHealthy)
	}
}
