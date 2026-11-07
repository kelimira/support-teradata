package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// ProtocolError means the server answered in a protocol this agent does not
// speak. The contract says an agent that hears one exits with a clear message
// rather than report nonsense, so the runtime treats it as fatal.
type ProtocolError struct {
	Heard string
}

func (e *ProtocolError) Error() string {
	return fmt.Sprintf("the server speaks protocol %q and this agent speaks %q", e.Heard, protocol.Version)
}

// AuthError is a 401 or 403. It is terminal for reporting and never for the
// stream: the runtime logs it, keeps reading into the ledger, and tries again
// slowly until the token works.
type AuthError struct {
	Status int
}

func (e *AuthError) Error() string {
	return fmt.Sprintf("the server refused the token (HTTP %d)", e.Status)
}

// StatusError is any other refusal. 409 on registration is one: another
// server already answers to this database name.
type StatusError struct {
	Status int
	Body   string
}

// Refusal is the code and message of a refusal's JSON body
// ({"error", "code"}), or empty strings when the body is not one.
func (e *StatusError) Refusal() (code, message string) {
	var body struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	if json.Unmarshal([]byte(e.Body), &body) != nil {
		return "", ""
	}
	return body.Code, body.Error
}

func (e *StatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("HTTP %d", e.Status)
	}
	return fmt.Sprintf("HTTP %d: %s", e.Status, e.Body)
}

// Client speaks the agent protocol to one server for one agent. It satisfies
// windower.Store once Register has given it an agent id.
type Client struct {
	base    string
	token   string
	version string
	agentID string
	http    *http.Client

	// retries is how many times a request is repeated on a 5xx or a network
	// failure before the error is returned. Each wait doubles from retryWait.
	retries   int
	retryWait time.Duration
	sleep     func(context.Context, time.Duration) error
}

// requestTimeout bounds every request. A server that accepts a connection and
// never answers would otherwise hold a tick, a heartbeat or a window for ever.
const requestTimeout = 30 * time.Second

// NewClient returns a client for a base URL and bearer token. version is what
// the X-Quell-Agent header carries. The token is held and never logged.
func NewClient(baseURL, token, version string) *Client {
	return &Client{
		base:      strings.TrimRight(baseURL, "/"),
		token:     token,
		version:   version,
		http:      &http.Client{Timeout: requestTimeout},
		retries:   4,
		retryWait: 500 * time.Millisecond,
		sleep: func(ctx context.Context, d time.Duration) error {
			select {
			case <-time.After(d):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
}

// AgentID is the id the server assigned, or "" before Register.
func (c *Client) AgentID() string { return c.agentID }

// Register announces this agent and learns its id.
func (c *Client) Register(ctx context.Context, r protocol.Registration) (protocol.Registered, error) {
	var out protocol.Registered
	if err := c.call(ctx, http.MethodPost, "/register", r, &out); err != nil {
		return out, err
	}
	if out.AgentID == "" {
		return out, errors.New("the server registered this agent under an empty id")
	}
	c.agentID = out.AgentID
	return out, nil
}

// Heartbeat reports health and learns whether to keep streaming.
func (c *Client) Heartbeat(ctx context.Context, h protocol.Heartbeat) (protocol.HeartbeatReply, error) {
	var out protocol.HeartbeatReply
	err := c.call(ctx, http.MethodPost, c.agentPath("/heartbeat"), h, &out)
	return out, err
}

// LastWindowEnd is where the last accepted window ended on a lineage.
func (c *Client) LastWindowEnd(ctx context.Context, lineage string) (evidence.Position, bool, error) {
	var out protocol.LastWindow
	q := url.Values{"lineage": {lineage}}
	if err := c.call(ctx, http.MethodGet, c.agentPath("/windows/last")+"?"+q.Encode(), nil, &out); err != nil {
		return evidence.Position{}, false, err
	}
	if !out.Found {
		return evidence.Position{}, false, nil
	}
	return out.Position, true, nil
}

// RulesConfig is the rules this agent judges by, read before every window.
func (c *Client) RulesConfig(ctx context.Context) (rules.Config, error) {
	var out protocol.RulesConfig
	if err := c.call(ctx, http.MethodGet, c.agentPath("/rules"), nil, &out); err != nil {
		return rules.Config{}, err
	}
	return out.Config(), nil
}

// SaveSnapshot stores a size sample and returns its id.
func (c *Client) SaveSnapshot(ctx context.Context, takenAt time.Time, sizes map[string]int) (string, error) {
	var out protocol.SnapshotSaved
	if err := c.call(ctx, http.MethodPost, c.agentPath("/snapshots"), protocol.Snapshot{TakenAt: takenAt.UTC(), Sizes: sizes}, &out); err != nil {
		return "", err
	}
	if out.SnapshotID == "" {
		return "", errors.New("the server stored a snapshot under an empty id")
	}
	return out.SnapshotID, nil
}

// SaveWindow stores a judged window. It returns nil ONLY when the server said
// accepted: true; the windower raises the acknowledgement floor on that
// return, so anything less must be an error.
func (c *Client) SaveWindow(ctx context.Context, w protocol.JudgedWindow) error {
	var out protocol.WindowSaved
	if err := c.call(ctx, http.MethodPost, c.agentPath("/windows"), w, &out); err != nil {
		return err
	}
	if !out.Accepted {
		return fmt.Errorf("the server answered the window ending at %s without accepting it", w.To.Raw)
	}
	return nil
}

// FindingsUnderReview lists the standing findings whose window ended after since.
func (c *Client) FindingsUnderReview(ctx context.Context, since time.Time) ([]protocol.UnderReview, error) {
	var out protocol.Review
	q := url.Values{"since": {since.UTC().Format(time.RFC3339Nano)}}
	if err := c.call(ctx, http.MethodGet, c.agentPath("/review")+"?"+q.Encode(), nil, &out); err != nil {
		return nil, err
	}
	return out.Findings, nil
}

// ResolveExplained marks a finding as explained by later activity. A 404 is
// not an error: a detection the server no longer has cannot be left standing,
// and failing the tick for it would fail every tick after.
func (c *Client) ResolveExplained(ctx context.Context, detectionID, detail string) error {
	err := c.call(ctx, http.MethodPost, c.agentPath("/detections/"+url.PathEscape(detectionID)+"/explained"), protocol.Explained{Detail: detail}, nil)
	var se *StatusError
	if errors.As(err, &se) && se.Status == http.StatusNotFound {
		return nil
	}
	return err
}

// Gap opens or closes a coverage gap and reports whether anything changed.
func (c *Client) Gap(ctx context.Context, g protocol.Gap) (bool, error) {
	var out protocol.GapChanged
	if err := c.call(ctx, http.MethodPost, c.agentPath("/gaps"), g, &out); err != nil {
		return false, err
	}
	return out.Changed, nil
}

// Retention records what the slot is costing the database.
func (c *Client) Retention(ctx context.Context, r protocol.Retention) error {
	return c.call(ctx, http.MethodPost, c.agentPath("/retention"), r, nil)
}

func (c *Client) agentPath(suffix string) string {
	return "/agents/" + url.PathEscape(c.agentID) + suffix
}

// call does one request, retrying on the failures a retry can fix, and
// decodes the reply into out when out is not nil.
func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	if strings.HasPrefix(path, "/agents/") && c.agentID == "" {
		return errors.New("not registered: the agent has no id yet")
	}
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return fmt.Errorf("encoding %s: %w", path, err)
		}
	}

	wait := c.retryWait
	for attempt := 0; ; attempt++ {
		err := c.once(ctx, method, path, body, out)
		if err == nil {
			return nil
		}
		if !retryable(err) || attempt >= c.retries || ctx.Err() != nil {
			return err
		}
		if err := c.sleep(ctx, wait); err != nil {
			return err
		}
		wait *= 2
	}
}

// transient marks an error a retry may fix: a 5xx or a failure to reach the
// server at all.
type transient struct{ error }

func (t transient) Unwrap() error { return t.error }

func retryable(err error) bool {
	var t transient
	return errors.As(err, &t)
}

func (c *Client) once(ctx context.Context, method, path string, body []byte, out any) error {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Quell-Agent", c.version)
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.http.Do(req)
	if err != nil {
		// The error from the transport can carry the URL, and the URL never
		// carries the token, so this is safe to return and to log.
		return transient{fmt.Errorf("%s %s: %w", method, path, err)}
	}
	defer resp.Body.Close()

	// Checked before the status: a server that does not speak this protocol
	// is not one whose 200 means anything either.
	//
	// But only a server that NAMES another protocol is one. A response with no
	// header at all came from whatever sits in front of the server: a gateway
	// answering 401 for a revoked token before the request reaches it, or a
	// load balancer's 502/503 while the server is being deployed. Measured on
	// UAT: one ordinary deploy of the server made every agent exit, and each
	// replacement task lost its ledger. Those are an auth failure and a
	// transient failure, and the stream must carry on through both.
	switch heard := resp.Header.Get("X-Quell-Protocol"); {
	case heard == protocol.Version:
	case heard != "":
		return &ProtocolError{Heard: heard}
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return &AuthError{Status: resp.StatusCode}
	default:
		return transient{fmt.Errorf("%s %s: HTTP %d from something that is not the server (no protocol header)",
			method, path, resp.StatusCode)}
	}

	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return &AuthError{Status: resp.StatusCode}
	case resp.StatusCode >= 500:
		return transient{&StatusError{Status: resp.StatusCode, Body: readSome(resp.Body)}}
	case resp.StatusCode >= 300:
		return &StatusError{Status: resp.StatusCode, Body: readSome(resp.Body)}
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decoding the reply to %s %s: %w", method, path, err)
	}
	return nil
}

// readSome returns the start of a body for an error message, and no more: an
// error page is not something to hold in memory in full.
func readSome(r io.Reader) string {
	b, _ := io.ReadAll(io.LimitReader(r, 1024))
	return strings.TrimSpace(string(b))
}
