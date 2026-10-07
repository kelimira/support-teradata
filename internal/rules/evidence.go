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
// So this reports the span in which destruction was OBSERVED, and the commit
// observed immediately before it. Neither is an onset estimate. LastCommitBefore
// is the transaction that committed just before FirstDestructive, in commit
// order: a fact about the stream, read the same way the span is. It is where a
// restore that undoes everything this finding saw would stop, which is why a UI
// may call it a recovery point. It is NOT a claim that the attack began after
// it: an attack whose earlier steps did not look destructive to this detector
// began before FirstDestructive, and possibly before LastCommitBefore too.
type Observed struct {
	// FirstDestructive and LastDestructive bound the observed destruction.
	// Recovery consumes these: whatever the onset was, it was not after
	// FirstDestructive.
	FirstDestructive *Point `json:"first_destructive,omitempty"`
	LastDestructive  *Point `json:"last_destructive,omitempty"`

	// LastCommitBefore is the last commit observed before FirstDestructive.
	// Inside the window it is that transaction. When FirstDestructive opened
	// the window it is the window's own start -- the previous window's last
	// commit -- completed by the windower from the ledger where it still holds
	// that transaction, and otherwise the commit position alone. Absent when
	// nothing preceded it -- a lineage whose first commit was destructive --
	// or when the caller judging the window did not say where it started.
	LastCommitBefore *Point `json:"last_commit_before,omitempty"`

	// TransactionsAfterLastCommitBefore is how many transactions of this
	// window committed after LastCommitBefore, the destructive ones included.
	// Absent exactly when LastCommitBefore is. It counts only this window:
	// what later windows committed is the server's to add.
	TransactionsAfterLastCommitBefore *int `json:"transactions_after_last_commit_before,omitempty"`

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
	want := make(map[string]bool, len(relations))
	for _, r := range relations {
		want[r] = true
	}
	return observe(envelopes, func(e evidence.Envelope) bool { return rewritesAny(e, want) })
}

// rewritesAny reports whether a transaction rewrote any of the named relations.
func rewritesAny(e evidence.Envelope, want map[string]bool) bool {
	if co := e.CountsOnly; co != nil {
		for _, r := range co.Relations {
			if want[r.Relation()] && r.Updated > 0 {
				return true
			}
		}
	}
	for _, c := range e.Changes {
		if c.Operation == evidence.OpUpdate && want[c.Schema+"."+c.Table] {
			return true
		}
	}
	return false
}

func observe(envelopes []evidence.Envelope, interesting func(evidence.Envelope) bool) Observed {
	var out Observed

	ordered := evidence.SortedByCommit(envelopes)
	for i, e := range ordered {
		if !interesting(e) {
			continue
		}
		out.Transactions++
		p := pointOf(e)
		if out.FirstDestructive == nil {
			out.FirstDestructive = &p
			if i > 0 {
				before := pointOf(ordered[i-1])
				after := len(ordered) - i
				out.LastCommitBefore, out.TransactionsAfterLastCommitBefore = &before, &after
			}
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

// PrecededBy completes LastCommitBefore for a span that began with the
// window's first transaction, where nothing inside the window precedes it.
// start is the commit the window opened after, and windowTransactions how many
// the window holds: all of them committed after start. A nil start -- nothing
// committed before this window on its lineage -- leaves the field absent, and
// a span that already has its predecessor is left alone.
func (o *Observed) PrecededBy(start *Point, windowTransactions int) {
	if o == nil || o.FirstDestructive == nil || o.LastCommitBefore != nil || start == nil {
		return
	}
	p, n := *start, windowTransactions
	o.LastCommitBefore, o.TransactionsAfterLastCommitBefore = &p, &n
}

// StartsAt reports whether the span's predecessor is the window's start
// position, so the caller that knows more about that commit can fill it in.
func (o *Observed) StartsAt(start Point) bool {
	return o != nil && o.LastCommitBefore != nil && *o.LastCommitBefore == start
}

// Destructive names, by commit ordinal, every transaction in the evidence of
// a finding over these envelopes: what removed rows (deletion or truncation),
// what rewrote a relation a raised overwrite finding is about, and what a
// corruption finding's verdict named by commit. It is the "destructive" mark a
// window's commit list carries, so it is read with the same predicates the
// findings' spans were, and carries no row content.
func Destructive(envelopes []evidence.Envelope, findings []Finding, corrupted []CorruptedColumn) map[uint64]bool {
	out := map[uint64]bool{}
	for _, e := range envelopes {
		if destroys(e) {
			out[e.Commit.Ordinal] = true
		}
	}
	corruption := false
	for _, f := range findings {
		corruption = corruption || f.Detector == DetectorCorruption
		if f.Verdict == VerdictNoDestruction || f.Detector != DetectorBulkOverwrite {
			continue
		}
		want := map[string]bool{}
		for _, r := range f.Relations {
			want[r] = true
		}
		for _, e := range envelopes {
			if rewritesAny(e, want) {
				out[e.Commit.Ordinal] = true
			}
		}
	}
	for _, c := range corrupted {
		if !corruption {
			break
		}
		for _, commit := range c.Commits {
			out[commit] = true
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
