package corpus

import "fmt"

// Key distributions. Which of these a scenario uses is the whole point of that
// scenario: key-range shape is a discriminator, and its assumption — that a
// primary key is monotonic and correlated with the delete predicate — is false
// often enough that the corpus has to contain both cases.

// PrefixKeys returns count contiguous keys starting at from, ascending.
//
// This is what a retention purge looks like on a monotonic key: the oldest rows
// are the lowest keys, so a deletion is a low contiguous prefix of the key
// space. It is the shape key-range analysis was designed to recognise.
func PrefixKeys(from, count int) []string {
	out := make([]string, count)
	for i := range out {
		out[i] = fmt.Sprintf("%d", from+i)
	}
	return out
}

// ScatteredKeys returns count distinct keys spread across [1, space].
//
// This is what a soft-delete sweep looks like: rows were flagged at arbitrary
// points in the table's life, so the deleted keys have no locality at all. It
// is also what destruction looks like, which is exactly the problem — the same
// shape arrives from a benign job and from an attack.
func ScatteredKeys(seed uint64, count, space int) []string {
	r := newRNG(seed)
	seen := make(map[int]struct{}, count)
	out := make([]string, 0, count)
	for len(out) < count {
		k := r.intn(space) + 1
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, fmt.Sprintf("%d", k))
	}
	return out
}

// UUIDKeys returns count version-4-shaped identifiers.
//
// A UUIDv4 primary key carries no time locality whatsoever, so an ordinary
// nightly purge on such a table deletes keys spread across the entire key
// space — at the highest volume of any benign job. Key-range analysis returns
// the destruction answer here, on completely routine traffic.
//
// These are shaped like UUIDv4 and are deliberately NOT random: the corpus has
// to regenerate byte-identically.
func UUIDKeys(seed uint64, count int) []string {
	r := newRNG(seed)
	out := make([]string, count)
	for i := range out {
		hi, lo := r.next(), r.next()
		out[i] = fmt.Sprintf("%08x-%04x-4%03x-%04x-%012x",
			uint32(hi>>32),
			uint16(hi>>16),
			uint16(hi)&0x0FFF,
			(uint16(lo>>48)&0x3FFF)|0x8000,
			lo&0xFFFFFFFFFFFF)
	}
	return out
}

// WholeRangeKeys returns count keys spanning the full key space evenly.
//
// Destruction takes the table, not a slice of it, so the deleted keys reach
// from the lowest to the highest. Evenly spaced rather than scattered so that a
// fixture using it is visibly different from ScatteredKeys when read.
func WholeRangeKeys(count, space int) []string {
	if count <= 0 {
		return nil
	}
	step := space / count
	if step < 1 {
		step = 1
	}
	out := make([]string, 0, count)
	for k := 1; len(out) < count && k <= space; k += step {
		out = append(out, fmt.Sprintf("%d", k))
	}
	return out
}
