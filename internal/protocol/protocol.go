// Package protocol is the agent's wire contract, api/agent/openapi.yaml, as Go
// types.
//
// The JSON field names here ARE the contract: the OpenAPI document is the
// specification and these structs are its transcription, so a name that
// differs between the two is a defect in this file. Nothing here carries row
// content. A window carries counts, a verdict and the finding; keys never
// leave the agent.
//
// It is its own package so that the windower, which produces windows, and the
// HTTP client, which sends them, agree on one type without either importing
// the other.
package protocol

import (
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// Version is the protocol this agent speaks, sent and checked as the
// X-Quell-Protocol header.
const Version = "1"

// Registration announces an agent. POST /register.
type Registration struct {
	ParentAgentID string `json:"parent_agent_id,omitempty"`
	ScanOnly      bool   `json:"scan_only,omitempty"`
	// Engine names the database product. Omitted for PostgreSQL, so its registrations are unchanged.
	Engine           string `json:"engine,omitempty"`
	Name             string `json:"name"`
	AgentVersion     string `json:"agent_version"`
	Host             string `json:"host"`
	Port             int    `json:"port"`
	Database         string `json:"database"`
	User             string `json:"user,omitempty"`
	Slot             string `json:"slot"`
	Publication      string `json:"publication"`
	ServerVersion    string `json:"server_version"`
	SystemIdentifier string `json:"system_identifier"`
	Lineage          string `json:"lineage"`

	// Rebind asks the server to move this database's record to this
	// system identifier. Sent only after a registration was refused with
	// CodeSystemIdentifierChanged: a major-version upgrade or a restore gave
	// the server a new identity (elastio/blue-stack#18080).
	Rebind bool `json:"rebind,omitempty"`
	// RebindAllowHostChange is the operator's word that the database now
	// answers at another host or port (a restore to a new endpoint).
	RebindAllowHostChange bool `json:"rebind_allow_host_change,omitempty"`
}

// Codes a 409 on registration carries.
const (
	// CodeConflict: another server is registered under this database name.
	CodeConflict = "CONFLICT"
	// CodeSystemIdentifierChanged: this key's database is registered under
	// another system identifier; register again with Rebind.
	CodeSystemIdentifierChanged = "SYSTEM_IDENTIFIER_CHANGED"
	// CodeRebindRefused: a rebind was asked for and refused; the error says
	// why and what to do.
	CodeRebindRefused = "REBIND_REFUSED"
)

// Registered is the reply to a registration.
type Registered struct {
	AgentID                  string `json:"agent_id"`
	HeartbeatIntervalSeconds int    `json:"heartbeat_interval_seconds"`
	Disabled                 bool   `json:"disabled"`
	// Settings are applied before the stream starts, so a restarted agent
	// does not run on its deployed values until its first heartbeat.
	Settings *AgentSettings `json:"settings,omitempty"`
	// ReboundFrom is the system identifier the server moved this database's
	// record from, on the registration that did it.
	ReboundFrom string `json:"rebound_from,omitempty"`
}

// Statuses an agent reports in a heartbeat.
const (
	StatusConnecting  = "connecting"
	StatusStreaming   = "streaming"
	StatusDegraded    = "degraded"
	StatusUnreachable = "unreachable"
)

// Heartbeat is what the stream and the slot look like from the agent's side.
// POST /agents/{id}/heartbeat.
type Heartbeat struct {
	EDScanVersion  int        `json:"ed_scan_version"`
	EDScans        bool       `json:"ed_scans"`
	At             time.Time  `json:"at"`
	Status         string     `json:"status"`
	Detail         string     `json:"detail,omitempty"`
	Stream         *Stream    `json:"stream,omitempty"`
	Slot           *Slot      `json:"slot,omitempty"`
	LastAcceptedAt *time.Time `json:"last_accepted_at,omitempty"`

	// What the agent runs in, so the server can tell a customer when to size
	// up. Each is absent when the agent cannot read it.
	//
	// MemoryLimitBytes is the task's or container's memory limit.
	MemoryLimitBytes *int64 `json:"memory_limit_bytes,omitempty"`
	// MemoryPeakBytes is the process's peak resident set size since it
	// started: the kernel's VmHWM. Resident memory, not Go heap: it is the
	// number the memory limit is enforced against.
	MemoryPeakBytes *int64 `json:"memory_peak_bytes,omitempty"`
	// TaskCPUMillis is the CPU limit in thousandths of a vCPU: 256 CPU units
	// on Fargate is 250.
	TaskCPUMillis *int64 `json:"task_cpu_millis,omitempty"`

	// Settings are the settings in force and the revision they came from.
	Settings *AppliedSettings `json:"settings,omitempty"`
}

// Stream is the replication connection as the agent sees it.
type Stream struct {
	Connected   bool               `json:"connected"`
	Position    *evidence.Position `json:"position,omitempty"`
	Confirmed   *evidence.Position `json:"confirmed,omitempty"`
	LastHeardAt *time.Time         `json:"last_heard_at,omitempty"`
	LastDataAt  *time.Time         `json:"last_data_at,omitempty"`
	// LagSeconds is how far behind the primary the agent is reading: the
	// time between the primary's clock in the latest keepalive or data frame
	// -- when the primary sent it -- and when the agent took it off the
	// stream. An approximation: it includes any skew between the two clocks,
	// and a negative difference, which only skew can produce, reads as zero.
	// Absent when nothing has arrived on this connection.
	LagSeconds *float64 `json:"lag_seconds,omitempty"`
}

// Slot is the replication slot as the server reports it.
type Slot struct {
	Exists    bool   `json:"exists"`
	Active    bool   `json:"active"`
	Status    string `json:"status,omitempty"`
	HeldBytes uint64 `json:"held_bytes"`
}

// HeartbeatReply says whether the customer has turned the agent off.
type HeartbeatReply struct {
	Disabled                 bool           `json:"disabled"`
	HeartbeatIntervalSeconds int            `json:"heartbeat_interval_seconds,omitempty"`
	Settings                 *AgentSettings `json:"settings,omitempty"`
}

// AgentSettings is what an admin set for this agent in Elastio. A nil field
// means the value the agent was deployed with. The agent checks each one
// against its bounds (agent.ApplySettings) and refuses what does not pass.
type AgentSettings struct {
	Revision             int64 `json:"revision"`
	WindowIdleSeconds    *int  `json:"window_idle_seconds,omitempty"`
	WindowMaxSpanSeconds *int  `json:"window_max_span_seconds,omitempty"`
	ReviewMinutes        *int  `json:"review_minutes,omitempty"`
	SizeSampleSeconds    *int  `json:"size_sample_seconds,omitempty"`
	// ContentAnalysis false turns content analysis off. True leaves it as
	// deployed: it cannot be turned on from the server.
	ContentAnalysis *bool `json:"content_analysis,omitempty"`
}

// AppliedSettings is what the agent runs with, reported in every heartbeat.
type AppliedSettings struct {
	Revision                 int64            `json:"revision"`
	WindowIdleSeconds        int              `json:"window_idle_seconds"`
	WindowMaxSpanSeconds     int              `json:"window_max_span_seconds"`
	ReviewMinutes            int              `json:"review_minutes"`
	SizeSampleSeconds        int              `json:"size_sample_seconds"`
	ContentAnalysis          bool             `json:"content_analysis"`
	ContentAnalysisAvailable bool             `json:"content_analysis_available"`
	Refused                  []SettingRefusal `json:"refused,omitempty"`
}

// SettingRefusal is a setting the agent did not apply, and why.
type SettingRefusal struct {
	Setting string `json:"setting"`
	Reason  string `json:"reason"`
}

// RulesConfig is what rules.Config and the per-relation limits become on the
// wire. GET /agents/{id}/rules.
type RulesConfig struct {
	ProportionThreshold float64         `json:"proportion_threshold"`
	SizesAreCounts      bool            `json:"sizes_are_counts"`
	RelationLimits      []RelationLimit `json:"relation_limits,omitempty"`
}

// RelationLimit is one customer ceiling. A nil pointer means no ceiling.
type RelationLimit struct {
	Relation         string `json:"relation"`
	MaxRowsDeleted   *int   `json:"max_rows_deleted,omitempty"`
	MaxRowsRewritten *int   `json:"max_rows_rewritten,omitempty"`
	MaxRowsCopied    *int   `json:"max_rows_copied,omitempty"`
}

// Config turns the wire form into what the rules read.
func (c RulesConfig) Config() rules.Config {
	out := rules.Config{ProportionThreshold: c.ProportionThreshold, SizesAreCounts: c.SizesAreCounts}
	for _, l := range c.RelationLimits {
		if l.MaxRowsDeleted != nil {
			if out.Limits == nil {
				out.Limits = map[string]int{}
			}
			out.Limits[l.Relation] = *l.MaxRowsDeleted
		}
		if l.MaxRowsRewritten != nil {
			if out.RewriteLimits == nil {
				out.RewriteLimits = map[string]int{}
			}
			out.RewriteLimits[l.Relation] = *l.MaxRowsRewritten
		}
		if l.MaxRowsCopied != nil {
			if out.CopyLimits == nil {
				out.CopyLimits = map[string]int{}
			}
			out.CopyLimits[l.Relation] = *l.MaxRowsCopied
		}
	}
	return out
}

// LastWindow is where the last accepted window ended. GET /agents/{id}/windows/last.
type LastWindow struct {
	Found    bool              `json:"found"`
	Position evidence.Position `json:"position,omitempty"`
}

// Snapshot is a sample of table sizes. POST /agents/{id}/snapshots.
type Snapshot struct {
	TakenAt time.Time      `json:"taken_at"`
	Sizes   map[string]int `json:"sizes"`
}

// SnapshotSaved is the reply to a snapshot.
type SnapshotSaved struct {
	SnapshotID string `json:"snapshot_id"`
}

// JudgedWindow is one closed run of the stream and its verdict.
// POST /agents/{id}/windows.
type JudgedWindow struct {
	Lineage        string            `json:"lineage"`
	From           evidence.Position `json:"from"` // exclusive
	To             evidence.Position `json:"to"`   // inclusive
	FirstCommitAt  time.Time         `json:"first_commit_at"`
	LastCommitAt   time.Time         `json:"last_commit_at"`
	Transactions   int               `json:"transactions"`
	Bytes          int               `json:"bytes"`
	ClosedBy       string            `json:"closed_by"`
	SnapshotBefore string            `json:"snapshot_before,omitempty"` // "" when no sample was taken
	SnapshotAfter  string            `json:"snapshot_after,omitempty"`
	Relations      []RelationCounts  `json:"relations,omitempty"`
	Findings       []rules.Finding   `json:"findings"`

	// Commits is every transaction the window judged, in commit order, with
	// what it did to each relation in counts. Sent only for a window holding
	// a finding whose verdict is not no_destruction, so an incident can show
	// the commits around the destruction without the evidence; absent
	// otherwise. At most MaxCommits, keeping those nearest the destructive
	// ones, with CommitsTruncated set when any were left out. Counts only:
	// no key and no value is ever in here.
	Commits          []Commit `json:"commits,omitempty"`
	CommitsTruncated bool     `json:"commits_truncated,omitempty"`
}

// MaxCommits bounds JudgedWindow.Commits.
const MaxCommits = 200

// Commit is one transaction of a judged window.
type Commit struct {
	TransactionRef string            `json:"transaction_ref"`
	Commit         evidence.Position `json:"commit"`
	CommitTime     time.Time         `json:"commit_time"`
	// Destructive is true when the transaction is in the evidence of a
	// finding in this window: it deleted, truncated, or rewrote what a
	// finding is about.
	Destructive bool `json:"destructive"`
	// Relations is what this one transaction did to each relation. Never
	// carries size_before: that is the window's, on JudgedWindow.Relations.
	Relations []RelationCounts `json:"relations"`
}

// RelationCounts is what a window saw of one relation: the numbers behind
// the verdict, sent so a UI can show them without the evidence.
type RelationCounts struct {
	Relation   string `json:"relation"`
	Inserted   int    `json:"inserted"`
	Updated    int    `json:"updated"`
	Deleted    int    `json:"deleted"`
	Truncated  bool   `json:"truncated,omitempty"`
	SizeBefore *int   `json:"size_before,omitempty"`
}

// WindowSaved is the reply to a window. Accepted is always true on 200; it is
// present so a body that is not this reply is never mistaken for acceptance.
type WindowSaved struct {
	Accepted bool   `json:"accepted"`
	WindowID string `json:"window_id,omitempty"`
}

// UnderReview is a standing finding later activity may yet explain.
type UnderReview struct {
	DetectionID string            `json:"detection_id"`
	Lineage     string            `json:"lineage"`
	From        evidence.Position `json:"from"`
	To          evidence.Position `json:"to"`
	SizesBefore map[string]int    `json:"sizes_before,omitempty"`
}

// Review is the reply to GET /agents/{id}/review.
type Review struct {
	Findings []UnderReview `json:"findings"`
}

// Explained marks a finding as explained. POST .../detections/{id}/explained.
type Explained struct {
	Detail string `json:"detail"`
}

// Gap states are the two things that can happen to a coverage gap.
const (
	GapOpen  = "open"
	GapClose = "close"
)

// Gap opens or closes a coverage gap. POST /agents/{id}/gaps.
type Gap struct {
	State   string         `json:"state"`
	Finding *rules.Finding `json:"finding,omitempty"` // required when State is open
	Detail  string         `json:"detail,omitempty"`  // why it closed
}

// GapChanged is the reply to a gap.
type GapChanged struct {
	Changed bool `json:"changed"`
}

// Retention is what the slot is costing the database. POST /agents/{id}/retention.
// Observation is retention.Assessment as it serialises.
type Retention struct {
	ObservedAt  time.Time `json:"observed_at"`
	Observation any       `json:"observation"`
}
