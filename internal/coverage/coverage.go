// Package coverage reports when the stream itself could not be read.
//
// A replication slot that is lost or missing means changes committed that this
// service will never see. That is not a detection, because nothing was
// observed, and it is not a clean bill either. It is recorded as its own
// finding so that silence from a database is never mistaken for evidence that
// nothing happened.
//
// The construction is cmd/quell-stream's gapFinding, lifted out of the
// command where it could not be imported, and reworded so that what a
// customer reads names their database rather than an internal component.
package coverage

import (
	"fmt"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// Reasons a gap is open.
const (
	ReasonMissing = "missing"
	ReasonLost    = "lost"
)

// Subject names what was being watched.
type Subject struct {
	SourceID string // stable identity, hashed into the finding id
	Name     string // what the customer calls the database
	Slot     string
	Lineage  string
}

// Gap turns a slot observation into a coverage-gap finding, and reports
// whether there is one. A slot that exists and is not lost is not a gap,
// however much write-ahead log it holds: that is a cost, reported elsewhere.
//
// lastAccepted is the LEDGER's last accepted position, never the server's
// confirmed position. The ledger is written before anything is acknowledged,
// so the server's position can trail what is actually held, and publishing it
// as "nothing after this was observed" is false whenever the two differ. The
// server's position is carried beside it, labelled as the server's.
func Gap(obs retention.Observation, s Subject, at time.Time, lastAccepted string) (rules.Finding, bool) {
	var reason string
	switch {
	case !obs.Exists:
		reason = ReasonMissing
	case strings.EqualFold(obs.Status, "lost"):
		reason = ReasonLost
	default:
		return rules.Finding{}, false
	}

	cov := &rules.Coverage{
		Slot:         s.Slot,
		Lineage:      s.Lineage,
		Reason:       reason,
		ObservedAt:   at.UTC().Format(time.RFC3339Nano),
		LastAccepted: lastAccepted,
	}
	if obs.Exists && obs.ConfirmedFlushLSN != 0 {
		cov.ServerConfirmed = formatLSN(obs.ConfirmedFlushLSN)
	}

	f := rules.Finding{
		RulesetVersion: rules.RulesetVersion,
		FeatureVersion: rules.FeatureVersion,
		Detector:       rules.DetectorCoverageGap,
		Verdict:        rules.VerdictUndecidable,
		Severity:       rules.SeverityNone,
		Coverage:       cov,
		Checks:         []rules.Check{{Name: "replication-slot", Applied: true, Detail: detail(cov)}},
		Explanation:    explanation(s.Name, cov),
	}
	return f.WithIdentity(s.SourceID), true
}

// detail and explanation are built from the one record, so the check and the
// finding cannot disagree about the same boundary.
func detail(c *rules.Coverage) string {
	var b strings.Builder
	if c.Reason == ReasonMissing {
		fmt.Fprintf(&b, "replication slot %q does not exist; the position it held went with it", c.Slot)
	} else {
		fmt.Fprintf(&b, "the server reports replication slot %q as lost; write-ahead log it still "+
			"required has been discarded", c.Slot)
	}
	if c.LastAccepted != "" {
		fmt.Fprintf(&b, "; evidence is held through %s, and what committed after it is unknown", c.LastAccepted)
	} else {
		b.WriteString("; no evidence is held, so no boundary can be stated")
	}
	if c.ServerConfirmed != "" {
		fmt.Fprintf(&b, " (the server had confirmed %s)", c.ServerConfirmed)
	}
	return b.String()
}

func explanation(name string, c *rules.Coverage) string {
	var b strings.Builder
	if c.Reason == ReasonMissing {
		fmt.Fprintf(&b, "replication slot %s is gone, and the position it held went with it. ", c.Slot)
	} else {
		fmt.Fprintf(&b, "the server reports replication slot %s as lost, so write-ahead log this slot still "+
			"required has been discarded. ", c.Slot)
	}
	if c.LastAccepted != "" {
		fmt.Fprintf(&b, "Evidence for %s is held through %s; what committed after that is unknown and "+
			"cannot be read from this database", name, c.LastAccepted)
	} else {
		fmt.Fprintf(&b, "No evidence is held for %s, so no boundary can be stated, and what committed "+
			"cannot be read from this database", name)
	}
	if c.ServerConfirmed != "" {
		fmt.Fprintf(&b, " (the server had confirmed %s)", c.ServerConfirmed)
	}
	b.WriteString(". Silence from this database is not evidence that nothing happened")
	return b.String()
}

// formatLSN renders a position the way PostgreSQL prints one.
func formatLSN(v uint64) string {
	return fmt.Sprintf("%X/%X", uint32(v>>32), uint32(v))
}
