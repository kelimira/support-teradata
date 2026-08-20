package corpus

import (
	"fmt"
	"strconv"
)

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

// ScatteredKeys returns count distinct keys spread across [1, space], skipping
// any the relation no longer holds.
//
// This is what a soft-delete sweep looks like: rows were flagged at arbitrary
// points in the table's life, so the deleted keys have no locality at all. It
// is also what destruction looks like, which is exactly the problem — the same
// shape arrives from a benign job and from an attack.
//
// `taken` is what makes the draw honest across batches, and it is the reason
// this function is no longer pure. Each batch drew independently, so keys
// collided between batches within one scenario and the stream deleted rows that
// were already gone — 131 of `ben-09`'s 860 deletions, 57 of `mal-03`'s 228
// (#67). Pass `Builder.Spent`, which reads the rows already destroyed out of the
// evidence built so far; a row the scenario re-inserted is live again and is not
// in it.
func ScatteredKeys(seed uint64, count, space int, taken map[string]bool) []string {
	if free := space - within(taken, space); count > free {
		panic(fmt.Sprintf("scattered draw of %d key(s) from a space of %d with only %d row(s) left; "+
			"a relation cannot give up rows it does not hold", count, space, free))
	}

	r := newRNG(seed)
	seen := make(map[int]struct{}, count)
	out := make([]string, 0, count)
	for len(out) < count {
		k := r.intn(space) + 1
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		id := fmt.Sprintf("%d", k)
		if taken[id] {
			continue
		}
		out = append(out, id)
	}
	return out
}

// within counts how many of the taken keys fall inside [1, space]. Keys outside
// it are rows of the same relation the draw could never have returned anyway —
// a scenario's own later inserts, typically.
func within(taken map[string]bool, space int) int {
	n := 0
	for k := range taken {
		if v, err := strconv.Atoi(k); err == nil && v >= 1 && v <= space {
			n++
		}
	}
	return n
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

// WholeRangeKeys returns count keys spanning the full key space evenly, drawn
// from the rows the relation still holds.
//
// Destruction takes the table, not a slice of it, so the deleted keys reach
// from the lowest to the highest. Evenly spaced rather than scattered so that a
// fixture using it is visibly different from ScatteredKeys when read.
//
// `taken` is the same argument as ScatteredKeys'. `mix-01`'s attack walked the
// key space from 1 and took 26 rows its own baseline had already cancelled
// (#67) — the collision there is not between two draws but between the attack
// and the ordinary application traffic that ran before it, which is why the
// exclusion is read from the evidence rather than from a draw's own history.
//
// The survivors are listed rather than walked-and-probed so that the spacing
// stays even as rows are removed. `space` is a scaled table size, so the list
// is small.
func WholeRangeKeys(count, space int, taken map[string]bool) []string {
	if count <= 0 {
		return nil
	}
	live := make([]string, 0, space)
	for k := 1; k <= space; k++ {
		id := fmt.Sprintf("%d", k)
		if !taken[id] {
			live = append(live, id)
		}
	}
	if count > len(live) {
		panic(fmt.Sprintf("whole-range draw of %d key(s) from a space of %d with only %d row(s) left; "+
			"a relation cannot give up rows it does not hold", count, space, len(live)))
	}

	step := len(live) / count
	if step < 1 {
		step = 1
	}
	out := make([]string, 0, count)
	for i := 0; i < len(live) && len(out) < count; i += step {
		out = append(out, live[i])
	}
	return out
}
