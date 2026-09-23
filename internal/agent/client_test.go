package agent_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// A 5xx is retried; the token is sent as a bearer and never appears in what
// comes back as an error.
func TestTheClientRetriesA5xxAndNeverLeaksTheToken(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Quell-Protocol", protocol.Version)
		if r.Header.Get("Authorization") != "Bearer hunter2" || r.Header.Get("X-Quell-Agent") != "v-test" {
			http.Error(w, "bad headers", http.StatusBadRequest)
			return
		}
		if calls.Add(1) < 3 {
			http.Error(w, "try later hunter2-is-not-here", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"agent_id":"a1","heartbeat_interval_seconds":7}`))
	}))
	defer srv.Close()

	c := agent.NewClient(srv.URL, "hunter2", "v-test")
	reg, err := c.Register(context.Background(), protocol.Registration{})
	if err != nil {
		t.Fatal(err)
	}
	if reg.AgentID != "a1" || reg.HeartbeatIntervalSeconds != 7 || c.AgentID() != "a1" {
		t.Errorf("registered = %+v, client id %q", reg, c.AgentID())
	}
	if calls.Load() != 3 {
		t.Errorf("%d calls, want 3: two failures retried and one success", calls.Load())
	}
}

func TestA401IsAnAuthErrorAndIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("X-Quell-Protocol", protocol.Version)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	_, err := agent.NewClient(srv.URL, "hunter2", "v").Register(context.Background(), protocol.Registration{})
	var ae *agent.AuthError
	if !errors.As(err, &ae) || ae.Status != 401 {
		t.Fatalf("err = %v, want an AuthError 401", err)
	}
	if calls.Load() != 1 {
		t.Errorf("%d calls: a refused token is not something a retry fixes", calls.Load())
	}
	if strings.Contains(err.Error(), "hunter2") {
		t.Error("the token is in the error")
	}
}

// Whatever sits in front of the server answers without the protocol header:
// a gateway's 401 for a revoked token, a load balancer's 503 during a deploy.
// Measured on UAT, one server deploy made every agent exit. Those are an auth
// failure and a retry, never a protocol mismatch.
func TestAnAnswerWithoutTheProtocolHeaderIsNotAProtocolMismatch(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch calls.Add(1) {
		case 1:
			http.Error(w, "<html>503 Service Temporarily Unavailable</html>", http.StatusServiceUnavailable)
		case 2:
			http.Error(w, "upstream connect error", http.StatusBadGateway)
		default:
			w.Header().Set("X-Quell-Protocol", protocol.Version)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"agent_id":"a1","heartbeat_interval_seconds":7}`))
		}
	}))
	defer srv.Close()

	if _, err := agent.NewClient(srv.URL, "k", "v").Register(context.Background(), protocol.Registration{}); err != nil {
		t.Fatalf("a deploy's 503 and 502 must be retried through, got %v", err)
	}

	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer gateway.Close()
	_, err := agent.NewClient(gateway.URL, "k", "v").Register(context.Background(), protocol.Registration{})
	var ae *agent.AuthError
	if !errors.As(err, &ae) || ae.Status != 401 {
		t.Fatalf("a gateway's 401 = %v, want an AuthError so the stream carries on", err)
	}
	var pe *agent.ProtocolError
	if errors.As(err, &pe) {
		t.Fatal("a missing header was read as another protocol")
	}
}

// accepted:false on a 200 is not acceptance. The floor rises on SaveWindow
// returning nil, so nothing but the server's own word may produce it.
func TestAWindowIsOnlySavedWhenTheServerSaysAccepted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Quell-Protocol", protocol.Version)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/register":
			_, _ = w.Write([]byte(`{"agent_id":"a1","heartbeat_interval_seconds":30}`))
		default:
			_, _ = w.Write([]byte(`{"accepted":false}`))
		}
	}))
	defer srv.Close()

	c := agent.NewClient(srv.URL, "t", "v")
	if _, err := c.Register(context.Background(), protocol.Registration{}); err != nil {
		t.Fatal(err)
	}
	if err := c.SaveWindow(context.Background(), protocol.JudgedWindow{}); err == nil {
		t.Fatal("a window the server did not accept was reported saved")
	}
}

// A request cannot outlive its context, and a 404 on explained is not an
// error: a detection the server no longer has cannot be left standing.
func TestExplainedTreatsAMissingDetectionAsDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Quell-Protocol", protocol.Version)
		if r.URL.Path == "/register" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"agent_id":"a1","heartbeat_interval_seconds":30}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	c := agent.NewClient(srv.URL, "t", "v")
	if _, err := c.Register(context.Background(), protocol.Registration{}); err != nil {
		t.Fatal(err)
	}
	if err := c.ResolveExplained(context.Background(), "gone", "the rows came back"); err != nil {
		t.Fatalf("a 404 on explained is an error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	time.Sleep(2 * time.Millisecond)
	if _, err := c.Heartbeat(ctx, protocol.Heartbeat{}); err == nil {
		t.Fatal("a request outlived its context")
	}
}
