// Command quell-ui serves Quell findings to the dbwatch demo dashboard.
//
// The dashboard is NOT reimplemented here. It is dbwatch's own `demo/web_ui.html`,
// served unmodified from wherever it lives, and it cannot tell that Quell is
// answering rather than the platform. That is the point of the demo: same
// dashboard, same shapes, different detection underneath.
//
// It speaks the two endpoints that page polls:
//
//	GET  /incidents                  the list it renders
//	GET  /signals/incident/{id}      the detail panel
//	POST /ingest                     a Quell finding, as `quell -json` emits it
//
// This is a DEMO SURFACE and deliberately not the integration. The real path is
// Quell emitting signals onto the dbwatch bus for the platform's own scoring
// engine to fold into incidents — see docs/design/integration.md. Here Quell
// synthesises the incident itself so the dashboard has something to draw
// without the whole platform running.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

func main() {
	addr := flag.String("addr", ":8000", "address to serve on; the dashboard defaults to localhost:8000")
	uiPath := flag.String("ui", defaultUI(), "path to dbwatch's demo/web_ui.html, served unmodified")
	flag.Parse()

	s := &server{byID: map[string]*incident{}, signals: map[string][]signal{}}

	mux := http.NewServeMux()
	mux.HandleFunc("/incidents", s.listIncidents)
	mux.HandleFunc("/signals/incident/", s.listSignals)
	mux.HandleFunc("/ingest", s.ingest)
	mux.HandleFunc("/", s.serveUI(*uiPath))

	switch body, err := os.ReadFile(*uiPath); {
	case err != nil:
		log.Printf("dashboard not found at %s — the API still works, but / will 404.", *uiPath)
		log.Printf("pass -ui with the path to dbwatch's demo/web_ui.html")
	case !strings.Contains(string(body), upstreamAPI):
		log.Printf("WARNING: %s no longer contains %q.", *uiPath, upstreamAPI)
		log.Printf("The dashboard will be served unchanged and may poll the wrong host —")
		log.Printf("which renders as an empty board, not as an error. Check its API_URL line.")
	default:
		log.Printf("dashboard: http://localhost%s  (dbwatch's page, API origin pointed at this server)", *addr)
	}
	log.Printf("post findings with:  quell -json ... | curl -s -XPOST --data-binary @- http://localhost%s/ingest", *addr)

	log.Fatal(http.ListenAndServe(*addr, mux))
}

func defaultUI() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return home + "/personal/greg/dbwatch/demo/web_ui.html"
}

// --- what Quell produces ----------------------------------------------------

type finding struct {
	FindingID string `json:"finding_id"`
	SourceID  string `json:"source_id"`
	Verdict   string `json:"verdict"`
	Severity  string `json:"severity"`

	// Detector names which detector produced this finding. Empty on findings
	// written before there was more than one, which is why the signals below
	// fall back rather than assuming.
	Detector string `json:"detector"`

	// Overwritten is the second detector's per-relation evidence. Without it
	// the board showed an in-place rewrite as a title and a benign-pattern
	// check and nothing else -- no relation, no row count, and no sign of which
	// detector had spoken.
	Overwritten []struct {
		Relation         string  `json:"relation"`
		RowsRewritten    int     `json:"rows_rewritten"`
		RowsUnidentified int     `json:"rows_unidentified"`
		CountExact       bool    `json:"count_exact"`
		TableSize        int     `json:"table_size"`
		SizeKnown        bool    `json:"size_known"`
		Share            float64 `json:"share"`
	} `json:"overwritten"`

	Tables []struct {
		Relation    string  `json:"relation"`
		RowsDeleted int     `json:"rows_deleted"`
		Truncated   bool    `json:"truncated"`
		TableSize   int     `json:"table_size"`
		SizeKnown   bool    `json:"size_known"`
		Proportion  float64 `json:"proportion"`
		Refilled    bool    `json:"refilled"`
	} `json:"tables"`

	RowsDeleted        int     `json:"rows_deleted"`
	RelationsTruncated int     `json:"relations_truncated"`
	Proportion         float64 `json:"proportion"`
	ProportionKnown    bool    `json:"proportion_known"`

	Observed struct {
		First struct {
			TransactionRef string `json:"transaction_ref"`
			CommitPosition string `json:"commit_position"`
			CommitTime     string `json:"commit_time"`
		} `json:"first_destructive"`
		Last struct {
			TransactionRef string `json:"transaction_ref"`
			CommitPosition string `json:"commit_position"`
			CommitTime     string `json:"commit_time"`
		} `json:"last_destructive"`
		DestructiveTransactions int `json:"destructive_transactions"`
	} `json:"observed"`

	Checks []struct {
		Name       string `json:"name"`
		Applied    bool   `json:"applied"`
		Suppresses bool   `json:"suppresses"`
		Raises     bool   `json:"raises,omitempty"`
		Reason     string `json:"reason"`
		Detail     string `json:"detail"`
	} `json:"benign_patterns_checked"`

	Gaps        []any  `json:"gaps"`
	Explanation string `json:"explanation"`
}

// --- what the dashboard expects ---------------------------------------------

type incident struct {
	ID                 string   `json:"id"`
	Title              string   `json:"title"`
	Severity           string   `json:"severity"`
	Status             string   `json:"status"`
	ThreatCategory     string   `json:"threat_category"`
	CompositeScore     float64  `json:"composite_score"`
	SourceDBID         string   `json:"source_db_id"`
	ActorUsername      *string  `json:"actor_username"`
	ActorClientIP      *string  `json:"actor_client_ip"`
	ActorApplication   *string  `json:"actor_application"`
	CreatedAt          string   `json:"created_at"`
	LastUpdatedAt      string   `json:"last_updated_at"`
	Timeline           []tl     `json:"timeline"`
	RecommendedActions []string `json:"recommended_actions"`
}

type tl struct {
	Time        string `json:"time"`
	Description string `json:"description"`
}

type signal struct {
	DetectorID   string  `json:"detector_id"`
	Title        string  `json:"title"`
	Detail       string  `json:"detail"`
	Severity     string  `json:"severity"`
	Confidence   float64 `json:"confidence"`
	TimestampUTC string  `json:"timestamp_utc"`
	Evidence     any     `json:"evidence"`
}

// --- server -----------------------------------------------------------------

type server struct {
	mu      sync.RWMutex
	order   []string
	byID    map[string]*incident
	signals map[string][]signal
}

func (s *server) listIncidents(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]*incident, 0, len(s.order))
	for _, id := range s.order {
		// Skip an id with no incident behind it. The dashboard does not tolerate
		// a null in this array -- its poll loop dereferences every element and
		// throws, which it reports as "Disconnected", i.e. as an empty board
		// rather than as an error. Found by a seeded mutation whose symptom was
		// a connection failure with nothing wrong with the connection.
		if inc := s.byID[id]; inc != nil {
			out = append(out, inc)
		}
	}
	// Newest first, which is what a dashboard reader expects.
	sort.SliceStable(out, func(i, j int) bool { return out[i].CreatedAt > out[j].CreatedAt })
	writeJSON(w, out)
}

func (s *server) listSignals(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/signals/incident/")
	s.mu.RLock()
	defer s.mu.RUnlock()
	writeJSON(w, s.signals[id])
}

func (s *server) ingest(w http.ResponseWriter, r *http.Request) {
	// A LOOP, because quell now emits one document per DETECTOR.
	//
	// Decode reads a single value and stops, which silently dropped everything
	// after the first -- so a window with an in-place rewrite beside a deletion
	// showed one incident on the board and looked like the second detector had
	// found nothing.
	dec := json.NewDecoder(r.Body)
	var accepted []finding
	for {
		var f finding
		err := dec.Decode(&f)
		if err == io.EOF {
			break
		}
		if err != nil {
			http.Error(w, "not a finding: "+err.Error(), http.StatusBadRequest)
			return
		}
		accepted = append(accepted, f)
	}
	if len(accepted) == 0 {
		http.Error(w, "no finding in the body", http.StatusBadRequest)
		return
	}

	var inc *incident
	var n int
	for _, f := range accepted {
		i, sigs := convert(f)
		inc = i
		s.mu.Lock()
		if _, seen := s.byID[i.ID]; !seen {
			s.order = append(s.order, i.ID)
		}
		s.byID[i.ID] = i
		s.signals[i.ID] = sigs
		n = len(s.order)
		s.mu.Unlock()
	}

	log.Printf("ingested %s  %s  (%d incident(s) held)", inc.ID, inc.Severity, n)
	writeJSON(w, map[string]string{"id": inc.ID})
}

// serveUI serves dbwatch's dashboard with ONE substitution: the hard-coded API
// origin is rewritten so the page talks to whoever served it.
//
// The file ships with `let API_URL = 'http://localhost:8000'`, which is the
// platform's address. Served from here on any other port the dashboard loads,
// renders, and then quietly polls a machine that is not answering — a blank
// board with a red connection dot, which in front of an audience looks like the
// detector found nothing rather than like a wrong port.
//
// The page is otherwise untouched, and the substitution is asserted at startup
// so a change to that line upstream fails loudly instead of silently restoring
// the problem.
func (s *server) serveUI(path string) http.HandlerFunc {
	// A nonce per server start. Every run serves the dashboard from a URL no
	// browser has seen, so a cached copy can never be used.
	//
	// Cache-Control alone is not enough and that is the whole reason this exists:
	// a browser that loaded the page from an EARLIER run -- before the header, or
	// from a different server on the same port -- holds a copy pointing at the
	// wrong API origin and never asks again. It renders as "Disconnected" over an
	// empty board, which looks exactly like a detector that found nothing.
	// Verified in a real browser: the header did not clear it, a fresh URL did.
	nonce := strconv.FormatInt(time.Now().UnixNano(), 36)

	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("v") != nonce {
			http.Redirect(w, r, "/?v="+nonce, http.StatusFound)
			return
		}
		body, err := os.ReadFile(path)
		if err != nil {
			http.Error(w, "dashboard not found at "+path, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		// No caching, deliberately. A browser that loaded this page against an
		// earlier run keeps the old API origin and then polls a host that is not
		// answering -- which renders as "Disconnected" and an empty board, and
		// looks exactly like a detector that found nothing. Cost me one confused
		// verification pass; it would cost more in front of an audience.
		w.Header().Set("Cache-Control", "no-store, must-revalidate")
		_, _ = w.Write([]byte(strings.Replace(string(body), upstreamAPI, selfAPI, 1)))
	}
}

// The line as dbwatch ships it, and what it becomes. Relative, so the dashboard
// follows whatever origin served it.
const (
	upstreamAPI = "let API_URL = 'http://localhost:8000'"
	selfAPI     = "let API_URL = ''"
)

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	// The dashboard may be opened from a file:// or another port during a demo.
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Headers", "X-DBWatch-Key")
	_ = json.NewEncoder(w).Encode(v)
}

// --- the mapping ------------------------------------------------------------

// convert turns one Quell finding into the incident the dashboard draws and the
// signals behind it.
//
// The signal list is where the design shows through. Each destroyed relation is
// one signal, and SO IS EVERY BENIGN PATTERN THAT WAS CHECKED — including the
// ones that did not match. That is the whole "attributes, not vetoes" decision
// made visible: a reader sees that delete-then-refill was considered and why it
// was rejected, rather than seeing a verdict with the reasoning discarded.
func convert(f finding) (*incident, []signal) {
	when := f.Observed.First.CommitTime
	if when == "" {
		when = time.Now().UTC().Format(time.RFC3339Nano)
	}
	last := f.Observed.Last.CommitTime
	if last == "" {
		last = when
	}

	inc := &incident{
		ID:             f.FindingID,
		Title:          title(f),
		Severity:       severity(f),
		Status:         "OPEN",
		ThreatCategory: category(f),
		CompositeScore: score(f),
		SourceDBID:     f.SourceID,
		CreatedAt:      when,
		LastUpdatedAt:  last,
		// Left null on purpose. Quell has the field and cannot populate it from
		// the replication stream; the connector supplies it once events arrive
		// over the bus. Showing "unknown" beats inventing an actor.
		ActorUsername:    nil,
		ActorClientIP:    nil,
		ActorApplication: nil,
	}

	inc.Timeline = []tl{{
		Time: when,
		Description: fmt.Sprintf("first destructive transaction %s at %s",
			f.Observed.First.TransactionRef, f.Observed.First.CommitPosition),
	}}
	if f.Observed.DestructiveTransactions > 1 {
		inc.Timeline = append(inc.Timeline, tl{
			Time: last,
			Description: fmt.Sprintf("last destructive transaction %s at %s (%d in total)",
				f.Observed.Last.TransactionRef, f.Observed.Last.CommitPosition,
				f.Observed.DestructiveTransactions),
		})
	}
	inc.RecommendedActions = actions(f)

	var sigs []signal
	for _, t := range f.Tables {
		detail := fmt.Sprintf("%d rows removed", t.RowsDeleted)
		if t.Truncated {
			detail = "relation truncated"
		}
		if t.SizeKnown {
			detail += fmt.Sprintf(" from a table of %d — %.1f%% of it", t.TableSize, t.Proportion*100)
		} else {
			detail += "; table size unknown, so the share cannot be computed"
		}
		if t.Refilled {
			detail += ". The rows were repopulated."
		}
		sigs = append(sigs, signal{
			DetectorID:   "quell.relation_destruction",
			Title:        t.Relation,
			Detail:       detail,
			Severity:     severity(f),
			Confidence:   confidence(t.SizeKnown),
			TimestampUTC: when,
			Evidence:     t,
		})
	}

	// One signal per rewritten relation, named by the detector that produced
	// the finding rather than by a constant, so a reader can tell the two apart
	// on the board and the platform can correlate them.
	for _, o := range f.Overwritten {
		detail := fmt.Sprintf("%d rows rewritten in place", o.RowsRewritten)
		if !o.CountExact {
			detail = fmt.Sprintf("at least %d rows rewritten in place, with %d update(s) that "+
				"could not be identified to a row", o.RowsRewritten, o.RowsUnidentified)
		}
		switch {
		case o.SizeKnown && o.CountExact:
			detail += fmt.Sprintf(" — %.1f%% of a table of %d", o.Share*100, o.TableSize)
		case o.SizeKnown:
			detail += fmt.Sprintf(" — at least %.1f%% of a table of %d", o.Share*100, o.TableSize)
		default:
			detail += "; table size unknown, so the share cannot be computed"
		}
		detail += ". Nothing was deleted."
		sigs = append(sigs, signal{
			DetectorID:   detectorOf(f),
			Title:        o.Relation,
			Detail:       detail,
			Severity:     severity(f),
			Confidence:   confidence(o.SizeKnown && o.CountExact),
			TimestampUTC: when,
			Evidence:     o,
		})
	}

	for _, c := range f.Checks {
		state := "not matched"
		switch {
		case !c.Applied:
			state = "not applicable"
		case c.Suppresses:
			state = "MATCHED"
		case c.Raises:
			state = "EXCEEDED"
		}
		reason := c.Detail
		if c.Reason != "" {
			reason = c.Reason + " — " + c.Detail
		}
		// A CHECK THAT RAISED IS NOT A BENIGN PATTERN.
		//
		// Every check was emitted under quell.benign_pattern, so the one that
		// EXCEEDED a customer's declared ceiling -- the reason the finding
		// exists -- appeared on the board labelled as a benign pattern. A
		// raising check is the detector's own evidence and is named for it.
		from := "quell.benign_pattern"
		if c.Raises {
			from = detectorOf(f)
		}
		sigs = append(sigs, signal{
			DetectorID:   from,
			Title:        fmt.Sprintf("%s: %s", c.Name, state),
			Detail:       reason,
			Severity:     "INFO",
			Confidence:   1,
			TimestampUTC: when,
			Evidence:     c,
		})
	}

	return inc, sigs
}

func title(f finding) string {
	if f.Explanation != "" {
		return f.Explanation
	}
	return fmt.Sprintf("%d rows deleted", f.RowsDeleted)
}

// severity maps Quell's verdict and severity onto the five the dashboard draws.
//
// A finding is CRITICAL rather than HIGH when the whole of a relation went: the
// dashboard's top row is what a viewer reads first, and total loss of a table
// belongs there.
func severity(f finding) string {
	if f.Verdict != "finding" {
		if len(f.Gaps) > 0 {
			return "MEDIUM"
		}
		return "INFO"
	}
	if f.ProportionKnown && f.Proportion >= 0.999 {
		return "CRITICAL"
	}
	switch strings.ToLower(f.Severity) {
	case "high":
		return "HIGH"
	case "medium":
		return "MEDIUM"
	case "low":
		return "LOW"
	}
	return "HIGH"
}

func category(f finding) string {
	if f.Verdict != "finding" {
		return "POSTURE_CHANGE"
	}
	// The board has had an EXFILTRATION filter since it was dbwatch's page, and
	// nothing ever populated it. A bulk copy landing in a table that should not
	// receive one is the staging step of an exfiltration, and is the honest
	// category for it -- Quell sees the copy, not the read.
	if f.Detector == "quell.bulk_copy" {
		return "EXFILTRATION"
	}
	return "RANSOMWARE"
}

// score is the share of the worst-hit relation, which is the number a viewer is
// actually asking about. Unknown proportion scores low rather than zero: the
// destruction happened whether or not the denominator was available.
func score(f finding) float64 {
	if f.ProportionKnown {
		return f.Proportion * 100
	}
	return 25
}

func confidence(sizeKnown bool) float64 {
	if sizeKnown {
		return 1
	}
	return 0.5
}

func actions(f finding) []string {
	if f.Verdict != "finding" {
		return []string{"No action. Recorded for the evidence trail."}
	}
	return []string{
		fmt.Sprintf("Restore to immediately before commit %s (%s).",
			f.Observed.First.CommitPosition, f.Observed.First.CommitTime),
		"This is where destruction was SEEN, not where it began — no onset estimate is made.",
		fmt.Sprintf("Confirm with the owner of source %q whether a job accounts for this.", f.SourceID),
	}
}

// detectorOf names the detector a signal came from.
//
// From the finding, with a fallback: a finding written before Quell had more
// than one detector carries no name, and inventing one would be worse than
// saying which detector this board has always assumed.
func detectorOf(f finding) string {
	if f.Detector != "" {
		return f.Detector
	}
	return "quell.bulk_deletion"
}
