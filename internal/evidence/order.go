package evidence

import "sort"

// SortedByCommit returns the envelopes in commit order, leaving the input
// untouched.
//
// Commit order is the only ordering that means anything here. Delivery order is
// an accident of the transport — a replay, a reconnect or a batched read can
// present the same transactions in a different sequence, and any feature or
// finding computed from slice position would change with it. This package's
// contract is that the same evidence yields the same answer however it arrives.
//
// Ties break on Commit.Ordinal rather than on sort stability. Two transactions
// committing in the same microsecond are common, and a stable sort resolves them
// by INPUT order — which is delivery order, precisely what this exists to
// eliminate. The ordinal is intrinsic to the evidence.
//
// It lives here rather than in a caller because more than one stage needs it, and
// two implementations of "commit order" that disagree would be very hard to see.
func SortedByCommit(envelopes []Envelope) []Envelope {
	out := make([]Envelope, len(envelopes))
	copy(out, envelopes)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i].CommitTime.Time(), out[j].CommitTime.Time()
		if !a.Equal(b) {
			return a.Before(b)
		}
		return out[i].Commit.Ordinal < out[j].Commit.Ordinal
	})
	return out
}
