package features

import (
	"fmt"
	"math"
	"sort"
	"strings"
)

// Pair is two scenarios the corpus puts under maximum pressure, and the reason
// they are hard.
type Pair struct {
	A, B string
	Why  string
}

// RiskyPairs are the comparisons the product hypothesis actually rests on.
//
// If a pair does not separate on any feature, that is the answer to the
// hypothesis rather than a defect to tune away — and it is far cheaper to learn
// here than after a detector has been built on the assumption that it does.
var RiskyPairs = []Pair{
	{"ben-08-purge-unbatched", "mal-01-mass-delete",
		"volumetrically identical by construction: one transaction, an arbitrary count, no batching, no tail"},
	{"ben-06-purge-monotonic-key", "mal-06-evasion-shaped-like-a-purge",
		"the evasion borrows the purge's batching, hour and key direction wholesale"},
	{"ben-10-gdpr-erasure", "mal-10a-erasure-mimic",
		"same relations, same cascade order, same fan-out; only timing differs, and a patient attacker removes that"},
	{"ben-10-gdpr-erasure", "mal-10b-per-relation-sweep",
		"the control: if fan-out cannot separate this, it cannot separate anything"},
	{"mal-05-ransom-note", "ben-05n-ransom-text-in-tickets",
		"identical text, different structure: content matching alone must not decide"},
	{"ben-06-purge-monotonic-key", "ben-07-purge-uuid-key",
		"the same job on a UUID key, where the key-shape features stop meaning anything"},
}

// Difference is one feature on which two scenarios differ.
type Difference struct {
	Feature string `json:"feature"`
	A       string `json:"a"`
	B       string `json:"b"`
	// Ratio is the larger value over the smaller. AgainstZero is separate
	// because a difference against zero has no finite ratio, and encoding an
	// infinity here would make the whole report unmarshallable — the struct
	// carries json tags and is one consumer away from being emitted.
	Ratio       float64 `json:"ratio,omitempty"`
	AgainstZero bool    `json:"against_zero,omitempty"`
}

// Separation is the comparison of one pair.
type Separation struct {
	A           string       `json:"a"`
	B           string       `json:"b"`
	Why         string       `json:"why"`
	Separates   bool         `json:"separates"`
	Differences []Difference `json:"differences"`
}

// Separate reports every feature on which two sets differ, most discriminating
// first.
//
// "Differ" is deliberately generous here. This stage is asking whether a signal
// exists at all, not whether a threshold can be drawn — a feature that differs
// by a hair still tells us where to look, and one that does not differ at all
// tells us not to bother.
func Separate(a, b Set, meta Pair) Separation {
	out := Separation{A: meta.A, B: meta.B, Why: meta.Why}

	num := func(name string, x, y float64) {
		if x == y {
			return
		}
		d := Difference{Feature: name, A: fmt.Sprintf("%g", x), B: fmt.Sprintf("%g", y)}
		if lo, hi := math.Min(x, y), math.Max(x, y); lo > 0 {
			d.Ratio = float64(int64(hi/lo*100+0.5)) / 100
		} else {
			// A difference against zero is the strongest separation available,
			// not the weakest. Leaving Ratio at zero sorted it last and then
			// the report truncated it away.
			d.AgainstZero = true
		}
		out.Differences = append(out.Differences, d)
	}
	str := func(name, x, y string) {
		if x != y {
			out.Differences = append(out.Differences, Difference{Feature: name, A: x, B: y})
		}
	}

	num("proportion", a.Proportion, b.Proportion)
	str("proportion_known", fmt.Sprintf("%t", a.ProportionKnown), fmt.Sprintf("%t", b.ProportionKnown))
	num("proportion_coverage", a.ProportionCoverage, b.ProportionCoverage)
	str("refill_after_truncate", fmt.Sprintf("%t", a.RefillAfterTruncate), fmt.Sprintf("%t", b.RefillAfterTruncate))
	num("modal_size", float64(a.ModalSize), float64(b.ModalSize))
	num("max_destructive", float64(a.MaxDestructive), float64(b.MaxDestructive))
	// The two key-shape numbers are compared ONLY when both sides measured one.
	//
	// An unmeasured shape is reported as zero, and a difference against zero is
	// ranked here as the strongest separation available — so comparing an absent
	// value would put "we could not measure this" at the top of the list as
	// though it were the finding. Measured: with key shape per relation, ben-06
	// against mal-06 reported `prefix_extent 0.283 vs 0 (against zero)` where
	// mal-06's 0 is an unobserved key range, not a shallow one.
	//
	// The difference in AVAILABILITY is still reported, by key_shape_known and
	// key_shape_coverage below, which is the honest form of that claim.
	if a.KeyShapeCoverage > 0 && b.KeyShapeCoverage > 0 {
		num("prefix_extent", a.PrefixExtent, b.PrefixExtent)
		num("key_density", a.KeyDensity, b.KeyDensity)
	}
	num("refill_ratio", a.RefillRatio, b.RefillRatio)
	num("distinct_days", float64(a.DistinctDays), float64(b.DistinctDays))
	num("modal_share", a.ModalShare, b.ModalShare)
	num("destructive_share", a.DestructiveShare, b.DestructiveShare)
	num("median_gap", a.MedianGap, b.MedianGap)
	num("span_seconds", a.SpanSeconds, b.SpanSeconds)
	num("transactions", float64(a.Transactions), float64(b.Transactions))
	num("relations_hit", float64(a.RelationsHit), float64(b.RelationsHit))
	num("distinct_sizes", float64(a.DistinctSizes), float64(b.DistinctSizes))
	// key_shape_known replaces numeric_keys, which asked the same question of the
	// whole window and therefore answered it about whichever relation had the
	// least usable key. key_shape_relation is deliberately NOT compared: it is a
	// label for which relation the two numbers above describe, and relation_set
	// already carries the structural claim about which relations were touched.
	str("key_shape_known", fmt.Sprintf("%t", a.KeyShapeKnown), fmt.Sprintf("%t", b.KeyShapeKnown))
	num("key_shape_coverage", a.KeyShapeCoverage, b.KeyShapeCoverage)
	str("composite_keys", fmt.Sprintf("%t", a.CompositeKeys), fmt.Sprintf("%t", b.CompositeKeys))
	str("extent_observed", fmt.Sprintf("%t", a.ExtentObserved), fmt.Sprintf("%t", b.ExtentObserved))
	str("relation_set", a.RelationSet, b.RelationSet)

	// Ordered by ratio so the strongest signal reads first, with a stable tie
	// break: the report is an artifact and must not depend on sort instability.
	sort.SliceStable(out.Differences, func(i, j int) bool {
		a, b := out.Differences[i], out.Differences[j]
		if a.AgainstZero != b.AgainstZero {
			return a.AgainstZero
		}
		if a.Ratio != b.Ratio {
			return a.Ratio > b.Ratio
		}
		return a.Feature < b.Feature
	})

	out.Separates = len(out.Differences) > 0
	return out
}

// Table renders a feature set as aligned text for a human reading the report.
func (s Set) Table() string {
	var b strings.Builder
	row := func(k string, v interface{}) { fmt.Fprintf(&b, "  %-18s %v\n", k, v) }
	row("transactions", s.Transactions)
	row("deletes", s.Deletes)
	row("inserts", s.Inserts)
	row("updates", s.Updates)
	row("truncates", s.Truncates)
	row("destructive_share", s.DestructiveShare)
	row("relations_hit", s.RelationsHit)
	row("modal_size", s.ModalSize)
	row("max_destructive", s.MaxDestructive)
	row("modal_share", s.ModalShare)
	row("distinct_sizes", s.DistinctSizes)
	row("composite_keys", s.CompositeKeys)
	row("proportion", s.Proportion)
	row("proportion_known", s.ProportionKnown)
	row("proportion_coverage", s.ProportionCoverage)
	row("prefix_extent", s.PrefixExtent)
	row("key_density", s.KeyDensity)
	row("key_shape_known", s.KeyShapeKnown)
	row("key_shape_coverage", s.KeyShapeCoverage)
	row("key_shape_relation", s.KeyShapeRelation)
	row("refill_ratio", s.RefillRatio)
	row("refill_after_truncate", s.RefillAfterTruncate)
	row("extent_observed", s.ExtentObserved)
	row("median_gap", s.MedianGap)
	row("relation_set", s.RelationSet)
	row("distinct_days", s.DistinctDays)
	row("span_seconds", s.SpanSeconds)
	return b.String()
}
