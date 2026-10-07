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

	// CarriedBefore is rows the stream carried out of each relation BEFORE
	// this window and after SizesBefore's estimate was made: removals the
	// before size does not yet reflect. PostgreSQL's estimate moves only
	// when the table is vacuumed or analysed, so after a large DELETE the
	// next window's before size still counts the deleted rows. Without this
	// they read as rows that vanished with no event, in the window after
	// the one that carried them. Nil means none. It changes only the
	// accounting for silent collapses; nothing about this window's own
	// destruction.
	CarriedBefore map[string]int64

	// ClosedBy states why the window ended where it did. It is carried onto
	// every finding so nothing downstream has to guess what a row-count limit
	// was measured over.
	ClosedBy string

	Config rules.Config

	// Start is the commit this window opened after: the previous window's
	// last, which is what a finding whose destruction began with this
	// window's first transaction reports as its last commit before. Nil when
	// nothing committed before this window on its lineage, or when the
	// caller cannot say. It changes no verdict and no finding id.
	Start *rules.Point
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
			carried(removedPerRelation(w.Envelopes, w.SizesBefore), w.CarriedBefore)))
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
	if c, ok := rules.EvaluateCorruption(w.Config.Corrupted); ok {
		commits := map[uint64]bool{}
		for _, col := range w.Config.Corrupted {
			for _, commit := range col.Commits {
				commits[commit] = true
			}
		}
		observed := &rules.Observed{}
		// The same commit order the sibling findings' Observed uses, so every
		// finding of one window names the same last commit before.
		ordered := evidence.SortedByCommit(w.Envelopes)
		for i, envelope := range ordered {
			if commits[envelope.Commit.Ordinal] {
				point := &rules.Point{TransactionRef: envelope.TransactionRef, CommitPosition: envelope.Commit.Raw, CommitTime: envelope.CommitTime.String()}
				if observed.FirstDestructive == nil {
					observed.FirstDestructive = point
					after := len(ordered) - i
					switch {
					case i > 0:
						prev := ordered[i-1]
						before := &rules.Point{TransactionRef: prev.TransactionRef, CommitPosition: prev.Commit.Raw, CommitTime: prev.CommitTime.String()}
						observed.LastCommitBefore, observed.TransactionsAfterLastCommitBefore = before, &after
					case w.Start != nil:
						start := *w.Start
						observed.LastCommitBefore, observed.TransactionsAfterLastCommitBefore = &start, &after
					}
				}
				observed.LastDestructive = point
				observed.Transactions++
			}
		}
		if observed.Transactions > 0 {
			c.Observed = observed
		}
		out = append(out, c.WithIdentity(w.SourceID))
	}
	if o, ok := rules.EvaluateOversized(w.Envelopes); ok {
		out = append(out, o.WithIdentity(w.SourceID))
	}
	for i := range out {
		out[i].WindowClosedBy = w.ClosedBy
		// Destruction that began with the window's first transaction is
		// preceded by the window's start; every detector's span is completed
		// the same way, after its own reading, so first and last are untouched.
		out[i].Observed.PrecededBy(w.Start, len(w.Envelopes))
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
		if co := e.CountsOnly; co != nil {
			for _, r := range co.Relations {
				if r.Deleted > 0 {
					out[r.Relation()] += int64(r.Deleted)
				}
				if r.Truncated > 0 {
					truncated[r.Relation()] = true
				}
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

// carried adds removals the stream carried before the window to what it
// carried within it.
func carried(within, before map[string]int64) map[string]int64 {
	for rel, n := range before {
		if n > 0 {
			within[rel] += n
		}
	}
	return within
}
