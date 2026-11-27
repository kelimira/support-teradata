package agent_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/edscan"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// fakeServer answers the whole agent contract in memory. It is what the
// runtime tests report to, and its knobs are the ways a real server
// misbehaves: refusing the token, failing to store windows, speaking another
// protocol, turning the agent off.
type fakeServer struct {
	*httptest.Server
	token string

	mu         sync.Mutex
	protocol   string
	refuse     int  // when non-zero, every request after registration gets this status
	holdWindow bool // when set, POST /windows answers 503
	disabled   bool
	heartbeat  int                     // heartbeat_interval_seconds handed out
	settings   *protocol.AgentSettings // handed out on register and every heartbeat

	agents      map[string]protocol.Registration // by agent id
	systemOf    map[string]string                // database name -> system identifier
	windows     []protocol.JudgedWindow
	windowTries int
	snapshots   []protocol.Snapshot
	resolved    map[string]string
	gaps        []protocol.Gap
	retention   []protocol.Retention
	heartbeats  []protocol.Heartbeat
	rules       protocol.RulesConfig
	refused     int // requests answered with refuse

	// The rebind knobs (elastio/blue-stack#18080). identityChanged makes a
	// registration under a known database name with another system
	// identifier a SYSTEM_IDENTIFIER_CHANGED refusal, as the real server
	// answers the database's own key, rather than a plain CONFLICT.
	// refuseRebind, when set, is the reason a rebind is refused with.
	identityChanged bool
	refuseRebind    string
	idOf            map[string]string // database name -> agent id
	registrations   []protocol.Registration

	// ED jobs: edQueue is handed out one per poll, edUpdates records what the
	// agent reports back for them.
	edQueue   []edscan.Work
	edUpdates []edscan.Update
}

func newFakeServer() *fakeServer {
	s := &fakeServer{
		token: "secret-token", protocol: protocol.Version, heartbeat: 30,
		agents: map[string]protocol.Registration{}, systemOf: map[string]string{}, resolved: map[string]string{},
		idOf: map[string]string{},
		rules: protocol.RulesConfig{ProportionThreshold: 0.6},
	}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

func (s *fakeServer) set(f func(*fakeServer)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(s)
}

func (s *fakeServer) snapshot() fakeServer {
	s.mu.Lock()
	defer s.mu.Unlock()
	agents := make(map[string]protocol.Registration, len(s.agents))
	for id, reg := range s.agents {
		agents[id] = reg
	}
	resolved := make(map[string]string, len(s.resolved))
	for id, detail := range s.resolved {
		resolved[id] = detail
	}
	return fakeServer{
		agents: agents, windows: append([]protocol.JudgedWindow(nil), s.windows...), windowTries: s.windowTries,
		snapshots: append([]protocol.Snapshot(nil), s.snapshots...), resolved: resolved, gaps: append([]protocol.Gap(nil), s.gaps...),
		retention: append([]protocol.Retention(nil), s.retention...), heartbeats: append([]protocol.Heartbeat(nil), s.heartbeats...),
		refused: s.refused, registrations: append([]protocol.Registration(nil), s.registrations...),
		edUpdates: append([]edscan.Update(nil), s.edUpdates...),
	}
}

func (s *fakeServer) serve(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	w.Header().Set("X-Quell-Protocol", s.protocol)
	if r.Header.Get("Authorization") != "Bearer "+s.token {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if r.Header.Get("X-Quell-Agent") == "" {
		http.Error(w, "no X-Quell-Agent header", http.StatusBadRequest)
		return
	}
	reply := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if v != nil {
			_ = json.NewEncoder(w).Encode(v)
		}
	}

	if r.Method == http.MethodPost && r.URL.Path == "/register" {
		var reg protocol.Registration
		if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.registrations = append(s.registrations, reg)
		refuse := func(code, message string) {
			reply(http.StatusConflict, map[string]string{"error": message, "code": code})
		}
		reboundFrom := ""
		if known, ok := s.systemOf[reg.Database]; ok && known != reg.SystemIdentifier {
			switch {
			case !s.identityChanged:
				refuse(protocol.CodeConflict, "another server is registered under this database name")
				return
			case !reg.Rebind:
				refuse(protocol.CodeSystemIdentifierChanged, "this database is registered with a different PostgreSQL system identifier")
				return
			case s.refuseRebind != "":
				refuse(protocol.CodeRebindRefused, s.refuseRebind)
				return
			}
			reboundFrom = known
		}
		s.systemOf[reg.Database] = reg.SystemIdentifier
		id, ok := s.idOf[reg.Database]
		if !ok {
			id = "agent-" + reg.SystemIdentifier
			s.idOf[reg.Database] = id
		}
		s.agents[id] = reg
		reply(http.StatusOK, protocol.Registered{AgentID: id, HeartbeatIntervalSeconds: s.heartbeat, Disabled: s.disabled,
			Settings: s.settings, ReboundFrom: reboundFrom})
		return
	}

	if s.refuse != 0 {
		s.refused++
		w.WriteHeader(s.refuse)
		return
	}

	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/agents/"), "/")
	if len(parts) < 2 {
		http.NotFound(w, r)
		return
	}
	if _, ok := s.agents[parts[0]]; !ok {
		http.NotFound(w, r)
		return
	}
	rest := "/" + strings.Join(parts[1:], "/")

	switch {
	case r.Method == http.MethodPost && rest == "/heartbeat":
		var h protocol.Heartbeat
		if err := json.NewDecoder(r.Body).Decode(&h); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.heartbeats = append(s.heartbeats, h)
		reply(http.StatusOK, protocol.HeartbeatReply{Disabled: s.disabled, HeartbeatIntervalSeconds: s.heartbeat, Settings: s.settings})

	case r.Method == http.MethodPost && rest == "/ed/work":
		if len(s.edQueue) == 0 {
			reply(http.StatusOK, nil)
			w.Write([]byte("null"))
			return
		}
		work := s.edQueue[0]
		s.edQueue = s.edQueue[1:]
		reply(http.StatusOK, work)

	case r.Method == http.MethodPost && strings.HasPrefix(rest, "/ed/jobs/"):
		var u edscan.Update
		if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.edUpdates = append(s.edUpdates, u)
		reply(http.StatusOK, map[string]bool{"cancelled": false})

	case r.Method == http.MethodGet && rest == "/rules":
		reply(http.StatusOK, s.rules)

	case r.Method == http.MethodGet && rest == "/windows/last":
		lineage := r.URL.Query().Get("lineage")
		out := protocol.LastWindow{}
		for _, win := range s.windows {
			if win.Lineage == lineage && (!out.Found || win.To.Ordinal > out.Position.Ordinal) {
				out.Found, out.Position = true, win.To
			}
		}
		reply(http.StatusOK, out)

	case r.Method == http.MethodPost && rest == "/snapshots":
		var snap protocol.Snapshot
		if err := json.NewDecoder(r.Body).Decode(&snap); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.snapshots = append(s.snapshots, snap)
		reply(http.StatusOK, protocol.SnapshotSaved{SnapshotID: fmt.Sprintf("snap-%d", len(s.snapshots))})

	case r.Method == http.MethodPost && rest == "/windows":
		s.windowTries++
		if s.holdWindow {
			http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
			return
		}
		var win protocol.JudgedWindow
		if err := json.NewDecoder(r.Body).Decode(&win); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		dup := false
		for _, have := range s.windows {
			if have.Lineage == win.Lineage && have.To.Ordinal == win.To.Ordinal {
				dup = true
			}
		}
		if !dup {
			s.windows = append(s.windows, win)
		}
		reply(http.StatusOK, protocol.WindowSaved{Accepted: true, WindowID: fmt.Sprintf("win-%d", len(s.windows))})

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
		reply(http.StatusOK, out)

	case r.Method == http.MethodPost && strings.HasPrefix(rest, "/detections/") && strings.HasSuffix(rest, "/explained"):
		id := strings.TrimSuffix(strings.TrimPrefix(rest, "/detections/"), "/explained")
		var e protocol.Explained
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		known := false
		for _, win := range s.windows {
			for _, f := range win.Findings {
				known = known || f.FindingID == id
			}
		}
		if !known {
			http.NotFound(w, r)
			return
		}
		s.resolved[id] = e.Detail
		w.WriteHeader(http.StatusNoContent)

	case r.Method == http.MethodPost && rest == "/gaps":
		var g protocol.Gap
		if err := json.NewDecoder(r.Body).Decode(&g); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		open := len(s.gaps) > 0 && s.gaps[len(s.gaps)-1].State == protocol.GapOpen
		changed := (g.State == protocol.GapOpen && !open) || (g.State == protocol.GapClose && open)
		if changed {
			s.gaps = append(s.gaps, g)
		}
		reply(http.StatusOK, protocol.GapChanged{Changed: changed})

	case r.Method == http.MethodPost && rest == "/retention":
		var ret protocol.Retention
		if err := json.NewDecoder(r.Body).Decode(&ret); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.retention = append(s.retention, ret)
		w.WriteHeader(http.StatusNoContent)

	default:
		http.NotFound(w, r)
	}
}

// lastPosition is the ledger position the newest heartbeat reported, or zero.
func (s *fakeServer) lastPosition() evidence.Position {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.heartbeats) - 1; i >= 0; i-- {
		if st := s.heartbeats[i].Stream; st != nil && st.Position != nil {
			return *st.Position
		}
	}
	return evidence.Position{}
}
