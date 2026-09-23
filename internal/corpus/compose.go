package corpus

import (
	"sort"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Compose merges several runs of transactions into one stream, ordered by
// commit time.
//
// It exists because every malicious scenario in the corpus begins at
// transaction zero, with no legitimate traffic before it. That makes boundary
// error trivially zero for any estimator that answers "the first destructive
// transaction" — a vacuous measurement of the claim the product rests on.
//
// The realistic incident is a database doing ordinary work for hours and then
// an attack starting inside it, and locating onset from within a stream already
// full of legitimate deletions is the actual problem.
//
// Positions are reassigned in commit order, because a source issues them
// monotonically and a merged stream that did not would be describing a database
// that cannot exist.
func Compose(sourceID string, parts ...[]evidence.Envelope) []evidence.Envelope {
	var all []evidence.Envelope
	for _, p := range parts {
		all = append(all, p...)
	}
	if len(all) == 0 {
		return nil
	}

	// Stable by commit time, then by the order the parts were given. Two
	// transactions committing in the same microsecond is possible on a real
	// source, and the tie has to break the same way every run.
	sort.SliceStable(all, func(i, j int) bool {
		return all[i].CommitTime.Time().Before(all[j].CommitTime.Time())
	})

	ordinal := uint64(0x1000)
	out := make([]evidence.Envelope, 0, len(all))
	for _, e := range all {
		begin := ordinal
		ordinal += uint64(len(e.Changes)) + 8

		e.SourceID = sourceID
		e.Begin = position(begin)
		e.Commit = position(ordinal)
		out = append(out, e)
	}
	return out
}

// OnsetOf reports the index of the first transaction containing a destructive
// change, and whether there is one.
//
// This is ground truth for a composed scenario, computed from the evidence
// rather than declared alongside it: a hand-written index would drift the first
// time a scenario changed, and an expectation that has quietly stopped
// describing its fixture is worse than none.
func OnsetOf(envelopes []evidence.Envelope) (int, bool) {
	for i, e := range envelopes {
		for _, c := range e.Changes {
			if c.Operation == evidence.OpDelete || c.Operation == evidence.OpTruncate {
				return i, true
			}
		}
	}
	return 0, false
}

// OnsetAfter reports the first destructive transaction at or after a commit
// time, which is what ground truth means for a stream whose baseline is itself
// full of legitimate deletions.
//
// In a quiet baseline the two agree. In a noisy one — a nightly purge already
// running when the attack starts — they do not, and the second is the honest
// one: the attack's onset is not the stream's first deletion.
func OnsetAfter(envelopes []evidence.Envelope, notBefore string) (int, bool) {
	t, err := evidence.NewTimestampFromLayout(notBefore)
	if err != nil {
		panic(err)
	}
	for i, e := range envelopes {
		if e.CommitTime.Time().Before(t.Time()) {
			continue
		}
		for _, c := range e.Changes {
			if c.Operation == evidence.OpDelete || c.Operation == evidence.OpTruncate {
				return i, true
			}
		}
	}
	return 0, false
}
