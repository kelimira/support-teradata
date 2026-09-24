package rules

import (
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Observed is what the stream actually carried about the destruction, as opposed
// to anything inferred from it.
//
// The distinction is the whole point. "Which transactions removed data" is a
// FACT: it is read off the stream and is true whatever any discriminator
// concludes. "Where the attack began" is an ESTIMATE, and a poor one today — no
// estimator is wired, and the two fixtures that would grade one are broken (#60,
// #67). Conflating them would let a recovery decision rest on a guess while
// looking like a reading.
//
// So this reports the span in which destruction was OBSERVED, and says nothing
// about onset. A recovery boundary is a stronger claim and belongs in a separate
// field, added when there is something honest to put in it.
type Observed struct {
	// FirstDestructive and LastDestructive bound the observed destruction.
	// Recovery consumes these: whatever the onset was, it was not after
	// FirstDestructive.
	FirstDestructive *Point `json:"first_destructive,omitempty"`
	LastDestructive  *Point `json:"last_destructive,omitempty"`

	// Transactions is how many carried destruction, so a consumer can tell one
	// large removal from a long campaign without re-reading the stream.
	Transactions int `json:"destructive_transactions"`

	// EvidenceIDs are the logical ids of the destructive transactions, which is
	// what the design's Finding schema points at the ledger with. Bounded: a
	// finding that inlines a million ids is not a finding anyone can read, and
	// the ledger holds the full set. Truncated is set when the list is partial,
	// so a short list is never mistaken for a complete one.
	EvidenceIDs []string `json:"evidence_ids,omitempty"`
	Truncated   bool     `json:"evidence_ids_truncated,omitempty"`
}

// Point identifies one transaction, in the three terms a recovery operator works
// in: the engine's own id, the log position, and the commit time.
type Point struct {
	TransactionRef string `json:"transaction_ref,omitempty"`
	CommitPosition string `json:"commit_position,omitempty"`
	CommitTime     string `json:"commit_time,omitempty"`
}

// maxInlineEvidence bounds EvidenceIDs. Chosen so a campaign of a few hundred
// transactions is fully listed while a mass deletion of millions is not.
const maxInlineEvidence = 200

// Observe reads the destructive span off the stream.
//
// Envelopes are consulted in COMMIT order, not delivery order: the first
// destructive transaction is the earliest one that committed, and reading slice
// position would make a shuffled replay report a different span. This package's
// features already sort for the same reason.
func Observe(envelopes []evidence.Envelope) Observed {
	return observe(envelopes, destroys)
}

// ObserveRewrites is Observe for the overwrite detector.
//
// A separate predicate rather than a wider destroys(), because the deletion
// detector's Observed reports where DESTRUCTION was seen and folding rewrites
// into that would move first/last for every existing finding. Two detectors ask
// two questions about one window and each is entitled to its own answer about
// when its own evidence appeared.
func ObserveRewrites(envelopes []evidence.Envelope) Observed {
	return observe(envelopes, rewrites)
}

// ObserveRewritesOf is ObserveRewrites narrowed to named relations, so the span
// a finding reports is the span of the evidence that produced it.
func ObserveRewritesOf(envelopes []evidence.Envelope, relations []string) Observed {
	if len(relations) == 0 {
		return observe(envelopes, rewrites)
	}
	want := make(map[string]struct{}, len(relations))
	for _, r := range relations {
		want[r] = struct{}{}
	}
	return observe(envelopes, func(e evidence.Envelope) bool {
		if co := e.CountsOnly; co != nil {
			for _, r := range co.Relations {
				if _, ok := want[r.Relation()]; ok && r.Updated > 0 {
					return true
				}
			}
		}
		for _, c := range e.Changes {
			if c.Operation != evidence.OpUpdate {
				continue
			}
			if _, ok := want[c.Schema+"."+c.Table]; !ok {
				continue
			}
			return true
		}
		return false
	})
}

func observe(envelopes []evidence.Envelope, interesting func(evidence.Envelope) bool) Observed {
	var out Observed

	ordered := evidence.SortedByCommit(envelopes)
	for _, e := range ordered {
		if !interesting(e) {
			continue
		}
		out.Transactions++
		p := pointOf(e)
		if out.FirstDestructive == nil {
			out.FirstDestructive = &p
		}
		last := p
		out.LastDestructive = &last

		if len(out.EvidenceIDs) < maxInlineEvidence {
			out.EvidenceIDs = append(out.EvidenceIDs, e.LogicalID())
		} else {
			out.Truncated = true
		}
	}
	return out
}

func destroys(e evidence.Envelope) bool {
	if co := e.CountsOnly; co != nil {
		for _, r := range co.Relations {
			if r.Deleted > 0 || r.Truncated > 0 {
				return true
			}
		}
	}
	for _, c := range e.Changes {
		if c.Operation == evidence.OpDelete || c.Operation == evidence.OpTruncate {
			return true
		}
	}
	return false
}

func rewrites(e evidence.Envelope) bool {
	if co := e.CountsOnly; co != nil {
		for _, r := range co.Relations {
			if r.Updated > 0 {
				return true
			}
		}
	}
	for _, c := range e.Changes {
		if c.Operation == evidence.OpUpdate {
			return true
		}
	}
	return false
}

func pointOf(e evidence.Envelope) Point {
	p := Point{TransactionRef: e.TransactionRef, CommitPosition: e.Commit.Raw}
	if !e.CommitTime.IsZero() {
		p.CommitTime = e.CommitTime.String()
	}
	return p
}
