// Command stub is a minimal receiver for the agent protocol, for the bench
// rig in bench/. It is NOT a server implementation: it keeps everything in
// memory, accepts one token, and exists so the agent can be measured without
// the platform. It mirrors the fake server in internal/agent's tests, plus two
// things a benchmark needs: every accepted window is printed as one JSON line
// with how long after its last commit it arrived, and GET /_stats (no auth)
// reports how many requests each endpoint has had.
//
//	go run ./bench/stub -addr :18080 -token bench-token
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

type server struct {
	token string

	mu        sync.Mutex
	agents    map[string]bool
	windows   []protocol.JudgedWindow
	snapshots []protocol.Snapshot
	resolved  map[string]string
	gapOpen   bool
	counts    map[string]int
	bodyBytes map[string]int64
	out       *json.Encoder
}

func main() {
	addr := flag.String("addr", ":18080", "listen address")
	token := flag.String("token", "bench-token", "bearer token the agent must send")
	flag.Parse()
	s := &server{
		token: *token, agents: map[string]bool{}, resolved: map[string]string{},
		counts: map[string]int{}, bodyBytes: map[string]int64{}, out: json.NewEncoder(os.Stdout),
	}
	log.Printf("stub listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, http.HandlerFunc(s.serve)))
}

func (s *server) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/_stats" {
		s.mu.Lock()
		defer s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"requests": s.counts, "body_bytes": s.bodyBytes, "windows": len(s.windows)})
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	w.Header().Set("X-Quell-Protocol", protocol.Version)
	if r.Header.Get("Authorization") != "Bearer "+s.token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	reply := func(v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	decode := func(key string, v any) bool {
		cr := &countingReader{r: r.Body}
		err := json.NewDecoder(cr).Decode(v)
		s.bodyBytes[key] += cr.n
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return false
		}
		return true
	}

	if r.Method == http.MethodPost && r.URL.Path == "/register" {
		s.counts["register"]++
		var reg protocol.Registration
		if !decode("register", &reg) {
			return
		}
		id := "agent-" + reg.SystemIdentifier
		s.agents[id] = true
		reply(protocol.Registered{AgentID: id, HeartbeatIntervalSeconds: 30})
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/agents/"), "/")
	if len(parts) < 2 || !s.agents[parts[0]] {
		http.NotFound(w, r)
		return
	}
	rest := "/" + strings.Join(parts[1:], "/")
	key := r.Method + " " + rest
	if strings.HasPrefix(rest, "/detections/") {
		key = r.Method + " /detections/*/explained"
	}
	s.counts[key]++

	switch {
	case r.Method == http.MethodPost && rest == "/heartbeat":
		var h protocol.Heartbeat
		if decode(key, &h) {
			reply(protocol.HeartbeatReply{HeartbeatIntervalSeconds: 30})
		}
	case r.Method == http.MethodGet && rest == "/rules":
		reply(protocol.RulesConfig{ProportionThreshold: 0.6})
	case r.Method == http.MethodGet && rest == "/windows/last":
		lineage := r.URL.Query().Get("lineage")
		out := protocol.LastWindow{}
		for _, win := range s.windows {
			if win.Lineage == lineage && (!out.Found || win.To.Ordinal > out.Position.Ordinal) {
				out.Found, out.Position = true, win.To
			}
		}
		reply(out)
	case r.Method == http.MethodPost && rest == "/snapshots":
		var snap protocol.Snapshot
		if decode(key, &snap) {
			s.snapshots = append(s.snapshots, snap)
			reply(protocol.SnapshotSaved{SnapshotID: fmt.Sprintf("snap-%d", len(s.snapshots))})
		}
	case r.Method == http.MethodPost && rest == "/windows":
		var win protocol.JudgedWindow
		if !decode(key, &win) {
			return
		}
		now := time.Now().UTC()
		s.windows = append(s.windows, win)
		var findings []string
		var oversized *rules.Oversized
		for _, f := range win.Findings {
			findings = append(findings, string(f.Detector)+"/"+string(f.Verdict)+"/"+string(f.Severity))
			if f.Oversized != nil {
				oversized = f.Oversized
			}
		}
		_ = s.out.Encode(map[string]any{
			"event": "window", "received_at": now, "to": win.To.Raw, "transactions": win.Transactions,
			"bytes": win.Bytes, "closed_by": win.ClosedBy, "last_commit_at": win.LastCommitAt,
			"seconds_after_last_commit": now.Sub(win.LastCommitAt).Seconds(), "findings": findings,
			"relations": win.Relations, "oversized": oversized,
		})
		reply(protocol.WindowSaved{Accepted: true, WindowID: fmt.Sprintf("win-%d", len(s.windows))})
	case r.Method == http.MethodGet && rest == "/review":
		since, _ := time.Parse(time.RFC3339Nano, r.URL.Query().Get("since"))
		out := protocol.Review{Findings: []protocol.UnderReview{}}
		for _, win := range s.windows {
			if !win.LastCommitAt.After(since) {
				continue
			}
			for _, f := range win.Findings {
				if f.Detector != rules.DetectorBulkDeletion || f.Verdict != rules.VerdictFinding {
					continue
				}
				if _, done := s.resolved[f.FindingID]; done {
					continue
				}
				var before map[string]int
				for i, snap := range s.snapshots {
					if fmt.Sprintf("snap-%d", i+1) == win.SnapshotBefore {
						before = snap.Sizes
					}
				}
				out.Findings = append(out.Findings, protocol.UnderReview{
					DetectionID: f.FindingID, Lineage: win.Lineage, From: win.From, To: win.To, SizesBefore: before,
				})
			}
		}
		reply(out)
	case r.Method == http.MethodPost && strings.HasPrefix(rest, "/detections/"):
		id := strings.TrimSuffix(strings.TrimPrefix(rest, "/detections/"), "/explained")
		var e protocol.Explained
		if decode(key, &e) {
			s.resolved[id] = e.Detail
			w.WriteHeader(http.StatusNoContent)
		}
	case r.Method == http.MethodPost && rest == "/gaps":
		var g protocol.Gap
		if decode(key, &g) {
			changed := (g.State == protocol.GapOpen) != s.gapOpen
			s.gapOpen = g.State == protocol.GapOpen
			reply(protocol.GapChanged{Changed: changed})
		}
	case r.Method == http.MethodPost && rest == "/retention":
		var ret protocol.Retention
		if decode(key, &ret) {
			w.WriteHeader(http.StatusNoContent)
		}
	default:
		http.NotFound(w, r)
	}
}

type countingReader struct {
	r interface{ Read([]byte) (int, error) }
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
