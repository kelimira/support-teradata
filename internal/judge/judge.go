// Package judge turns one window of evidence into findings.
//
// It holds no connection and consults no clock: the same evidence, sizes and
// limits in give the same findings out, byte for byte. That is what lets a
// stored window be re-judged under a later ruleset and lets the corpus stand
// as the gate for the agent and not only for cmd/quell.
package judge

import (
	"github.com/elastio/database-monitoring-agent/internal/enrich"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// Window is everything a verdict depends on.
type Window struct {
	SourceID  string
	Envelopes []evidence.Envelope

	// SizesBefore and SizesAfter are table sizes sampled either side of the
	// window, keyed "schema.table". Either may be nil: no sizes means no
	// proportions, which the rules report as undecidable, not as clean.
	SizesBefore map[string]int
	SizesAfter  map[string]int

	// ClosedBy states why the window ended where it did. It is carried onto
	// every finding so nothing downstream has to guess what a row-count limit
	// was measured over.
	ClosedBy string

	Config rules.Config
}

// Findings judges a window with every detector.
//
// The deletion finding is always returned, because "nothing was destroyed" is
// an answer worth recording. The overwrite and copy findings are returned only
// when they have something to say, matching cmd/quell's output surface.
func Findings(w Window) []rules.Finding {
	set := features.Compute(w.Envelopes, w.SizesBefore)

	var collapses []enrich.Delta
	if w.SizesBefore != nil && w.SizesAfter != nil {
		collapses = enrich.Collapses(enrich.Compare(
			snapshot(w.SizesBefore, 1),
			snapshot(w.SizesAfter, 2),
			removedPerRelation(w.Envelopes, w.SizesBefore)))
	}

	deletion := rules.EvaluateWithEnrichment(set, collapses, w.Config).
		WithObserved(w.Envelopes).
		WithIdentity(w.SourceID)
	overwrite := rules.EvaluateOverwrite(set, w.Config).
		WithObserved(w.Envelopes).
		WithIdentity(w.SourceID)
	copied := rules.EvaluateCopy(set, w.Config).
		WithIdentity(w.SourceID)

	out := []rules.Finding{deletion}
	for _, f := range []rules.Finding{overwrite, copied} {
		if f.Verdict != rules.VerdictNoDestruction {
			out = append(out, f)
		}
	}
	for i := range out {
		out[i].WindowClosedBy = w.ClosedBy
	}
	return out
}

func snapshot(sizes map[string]int, sequence int64) enrich.Snapshot {
	rows := make(map[string]int64, len(sizes))
	for rel, n := range sizes {
		rows[rel] = int64(n)
	}
	return enrich.Snapshot{Rows: rows, Sequence: sequence}
}

// removedPerRelation counts what the stream says left each relation. A
// truncate carries no row count, so it is charged the relation's whole size:
// anything less and a truncated table reads as an unexplained collapse.
func removedPerRelation(envelopes []evidence.Envelope, before map[string]int) map[string]int64 {
	out := map[string]int64{}
	truncated := map[string]bool{}
	for _, e := range envelopes {
		for _, c := range e.Changes {
			rel := c.Schema + "." + c.Table
			switch c.Operation {
			case evidence.OpDelete:
				out[rel]++
			case evidence.OpTruncate:
				truncated[rel] = true
			}
		}
	}
	for rel := range truncated {
		if n, ok := before[rel]; ok {
			out[rel] = int64(n)
		}
	}
	return out
}
