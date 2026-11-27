package agent_test

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/edscan"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

type notEncrypted struct{}

func (notEncrypted) AnalyzeFile(context.Context, string, ed.Parameters) (ed.Result, error) {
	return ed.Result{Classification: ed.NotEncrypted}, nil
}

func scanOnlyConfig(t *testing.T, server *fakeServer, url string, logger *log.Logger) agent.Config {
	return agent.Config{
		ServerURL: server.URL, APIKey: server.token, DatabaseURL: url, ScanOnly: true, OnDemandED: true,
		AgentVersion: "test", Log: logger,
		ContentAnalysis: &agent.ContentAnalysis{Addr: "unused:0", ScratchDir: t.TempDir(), Detector: notEncrypted{}},
	}
}

// Registration for PostgreSQL must stay byte-for-byte what it was: no engine field.
func TestRegistrationOmitsEngineUnlessSet(t *testing.T) {
	b, _ := json.Marshal(protocol.Registration{Name: "n", ScanOnly: true})
	if strings.Contains(string(b), "engine") {
		t.Fatalf("PostgreSQL registration carries an engine: %s", b)
	}
	b, _ = json.Marshal(protocol.Registration{Name: "n", Engine: "teradata"})
	if !strings.Contains(string(b), `"engine":"teradata"`) {
		t.Fatalf("%s", b)
	}
}

// An unreachable Teradata fails scan-only start-up with a message that holds no secret.
func TestTeradataUnreachableFailsWithoutSecrets(t *testing.T) {
	server := newFakeServer()
	defer server.Close()
	var logs strings.Builder
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	err := agent.Run(ctx, scanOnlyConfig(t, server, "teradata://dbc:hunter2@127.0.0.1:1/?sslmode=disable", log.New(&logs, "", 0)))
	if err == nil || strings.Contains(err.Error()+logs.String(), "hunter2") || strings.Contains(err.Error(), "teradata://") {
		t.Fatalf("err=%v logs=%q", err, logs.String())
	}
	if len(server.snapshot().registrations) != 0 {
		t.Fatal("registered although the database was unreachable")
	}
}

// The whole Teradata path with the fake server and a stub detector, against a real
// Teradata system: register, discover, scan for encryption, scan for corruption.
//
//	ELASTIO_DBMON_TEST_TERADATA_URL='teradata://user:pass@host:1025/?sslmode=disable' go test ./internal/agent -run LiveTeradata -v
func TestLiveTeradataAgentScanOnly(t *testing.T) {
	url := os.Getenv("ELASTIO_DBMON_TEST_TERADATA_URL")
	if url == "" {
		t.Skip("ELASTIO_DBMON_TEST_TERADATA_URL is not set; this test needs a Teradata system")
	}
	server := newFakeServer()
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cfg := scanOnlyConfig(t, server, url, log.New(io.Discard, "", 0))
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx, cfg) }()

	waitFor := func(what string, ok func(s *fakeServer) bool) *fakeServer {
		t.Helper()
		for end := time.Now().Add(2 * time.Minute); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
			if s := server.snapshot(); ok(&s) {
				return &s
			}
		}
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
	s := waitFor("registration", func(s *fakeServer) bool { return len(s.registrations) > 0 })
	reg := s.registrations[0]
	if reg.Engine != "teradata" || !reg.ScanOnly || reg.Lineage != "ed-only" || !strings.HasPrefix(reg.SystemIdentifier, "ed-only-") || reg.ServerVersion == "" || reg.User == "" || reg.Host == "" {
		t.Fatalf("registration: %+v", reg)
	}
	if b, _ := json.Marshal(reg); strings.Contains(string(b), "dbc:dbc") || strings.Contains(string(b), "password") {
		t.Fatalf("registration carries a secret: %s", b)
	}

	server.set(func(s *fakeServer) {
		s.edQueue = append(s.edQueue, edscan.Work{ID: "job-discover", Kind: "discover", Lease: "l1"})
	})
	s = waitFor("discovery", func(s *fakeServer) bool { return len(s.edUpdates) > 0 })
	var tables []edscan.Table
	for _, u := range s.edUpdates {
		if u.Status == "completed" {
			tables = u.Tables
		}
	}
	var mine []edscan.Table
	for _, tb := range tables {
		if strings.EqualFold(tb.Schema, "elastio") {
			mine = append(mine, tb)
		}
	}
	if len(mine) == 0 {
		t.Skip("no elastio database on this system")
	}
	for _, typ := range []string{"encryption", "corruption"} {
		server.set(func(s *fakeServer) {
			s.edUpdates = nil
			s.edQueue = append(s.edQueue, edscan.Work{ID: "job-" + typ, Kind: "scan", ScanType: typ, Tables: mine, BatchRows: 64, PauseMS: 0, MaxSeconds: 300, Lease: "l-" + typ})
		})
		s = waitFor(typ+" report", func(s *fakeServer) bool {
			for _, u := range s.edUpdates {
				if u.Status == "completed" || u.Status == "failed" {
					return true
				}
			}
			return false
		})
		var final edscan.Update
		for _, u := range s.edUpdates {
			if u.Status == "completed" || u.Status == "failed" {
				final = u
			}
		}
		r := final.Report
		if final.Status != "completed" || r == nil || r.Consistency != "per_table" || r.SnapshotAt != nil || len(r.Tables) != len(mine) || final.RowsScanned == 0 {
			t.Fatalf("%s: %+v", typ, final)
		}
		if typ == "corruption" && r.Outcome == "clean" {
			t.Fatal("a corruption scan must never be clean")
		}
		if b, _ := json.Marshal(final); strings.Contains(string(b), "dbc:dbc") {
			t.Fatalf("report carries a secret: %s", b)
		}
	}
	for _, h := range server.snapshot().heartbeats {
		if !h.EDScans {
			t.Fatalf("heartbeat does not advertise ED scans: %+v", h)
		}
	}
	cancel()
	<-done
}
