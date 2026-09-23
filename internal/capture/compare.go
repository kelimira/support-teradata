package capture

import (
	"fmt"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/features"
)

// This file answers one question: does captured traffic reach feature values
// the authored corpus never reaches?
//
// The trap it is built around is that a feature can be *absent* rather than
// small. `prefix_extent` is zero both when deletions are tightly packed at the
// head of a key range and when no key was recoverable at all. Comparing the
// second case against the corpus would report a confident finding about real
// traffic that is actually a statement about our parser. Every feature
// therefore declares the condition under which its value is evidence, and a
// feature that fails it is reported as not computable, with the reason, and is
// never scored as inside or outside.

// admissible reports whether a feature's value in this set is evidence, and if
// not, why not. The reason is carried to the report because "not computable"
// without a cause is the same dead end as a bare zero.
type comparable struct {
	name  string
	value func(features.Set) float64
	admit func(features.Set) (bool, string)

	// lo, hi bound the feature's domain when it has one. A share is bounded in
	// [0,1]; a ratio is not. The bound exists so that a corpus range covering
	// the whole domain can be recognised as unable to discriminate, rather than
	// read as thorough coverage. Measured on the authored corpus:
	// destructive_share, modal_share and refill_ratio all span 0..1, so a
	// min/max test against them can never report a captured value outside —
	// it would report agreement it never established.
	lo, hi  float64
	bounded bool
}

// changed reports whether the run contained any change at all. A share whose
// denominator is zero is undefined, and `features.Compute` returns 0 for it —
// which is the same value a genuinely computed zero produces.
func changed(s features.Set) (bool, string) {
	if s.Deletes+s.Inserts+s.Updates+s.Truncates == 0 {
		return false, "the run contained no changes, so a share of them is undefined"
	}
	return true, ""
}

// destroyed reports whether anything was destroyed, which is what quantisation
// is computed over: `quantisation(nil)` returns 0, so without this the absence of
// destruction is scored as the value zero.
//
// This counts TRUNCATEs, because a truncate is a destructive transaction and does
// enter the size histogram.
func destroyed(s features.Set) (bool, string) {
	if s.DistinctSizes == 0 {
		return false, "the run destroyed nothing, so there is no destruction to characterise"
	}
	return true, ""
}

// deleted reports whether anything was DELETED, which is a strictly narrower
// question than whether anything was destroyed.
//
// `features.refill` and the key-shape features iterate deleted relations only; a
// truncate carries no row count and no keys, so it contributes to neither. Gating
// them on `destroyed` admitted a truncate-and-reload run — `ben-11`, a benign ETL
// scenario the corpus already contains — and scored its `mean(nil)` as a measured
// refill ratio of 0. That is the same defect the first version of this file
// committed, displaced by exactly one predicate, which is why the two conditions
// are now separate rather than one convenient shared gate.
func deleted(s features.Set) (bool, string) {
	if s.Deletes == 0 {
		return false, "the run deleted nothing, so there is nothing whose refill or key range could be measured"
	}
	return true, ""
}

// comparables are the features that mean the same thing across runs of
// different sizes. Counts are deliberately absent: a capture of forty
// transactions and a fixture of three hundred differ in `transactions` for
// reasons that say nothing about whether the fixture is representative.
var comparables = []comparable{
	{name: "destructive_share", value: func(s features.Set) float64 { return s.DestructiveShare }, admit: changed, lo: 0, hi: 1, bounded: true},
	{name: "modal_share", value: func(s features.Set) float64 { return s.ModalShare }, admit: destroyed, lo: 0, hi: 1, bounded: true},
	{name: "refill_ratio", value: func(s features.Set) float64 { return s.RefillRatio }, admit: deleted},

	{name: "proportion", lo: 0, hi: 1, bounded: true,
		value: func(s features.Set) float64 { return s.Proportion },
		admit: func(s features.Set) (bool, string) {
			if ok, why := destroyed(s); !ok {
				return false, why
			}
			if !s.ProportionKnown {
				return false, fmt.Sprintf("only %.0f%% of destroyed relations had a known size", s.ProportionCoverage*100)
			}
			return true, ""
		}},

	// PrefixExtent and KeyDensity are measured per relation and reported for the
	// relation whose deleted keys reach furthest into its own key space. They are
	// computed against the key range OBSERVED — which includes keys seen on
	// inserts. When insert-side keys were not recovered the range is narrower
	// than reality and the value is quietly a different number, not a missing
	// one.
	//
	// This USED to be the instrument's own defect: the capture path took the
	// column named `id` as the key, so identical traffic keyed on `event_id`
	// yielded prefix_extent 0 with extent_observed FALSE against 0.6 with it
	// true. The key is now inferred from the relation's own DELETE lines, which
	// under replica identity DEFAULT carry the key and nothing else, so the
	// column's NAME no longer matters — measured, `id`, `event_id` and
	// `session_uuid` all give 0.6 with the extent observed.
	//
	// The gate is still needed for the case that remains: a relation only ever
	// seen through deletions has no observable key range at all, so its shape is
	// unmeasurable rather than zero, and both features gate on the same rule.
	{name: "prefix_extent", value: func(s features.Set) float64 { return s.PrefixExtent }, admit: keyShapeAdmissible, lo: 0, hi: 1, bounded: true},
	// key_density is deletes-for-relation over the key span, and a
	// delete-and-reload cycle deletes the same key repeatedly: measured 5 on
	// five cycles over ten fixed ids. Declaring it bounded at 1 would suppress
	// a real finding as `saturated`.
	{name: "key_density", value: func(s features.Set) float64 { return s.KeyDensity }, admit: keyShapeAdmissible},
}

// keyShapeAdmissible reports whether the capture measured a key shape at all.
//
// It asks for ONE measurable relation, not for all of them. That is a deliberate
// asymmetry with `proportion`, which requires full coverage, and the reason is
// that the two absences are different kinds of thing: an unresolved denominator
// is a catalog read we have not made yet, while a UUID key is permanently
// unmeasurable. Requiring full coverage here would switch both features off
// forever on any real database — which is precisely the defect #54 recorded,
// where a single UUID-keyed relation anywhere in the window disabled key shape
// for every relation in it, and both features were consequently unavailable in
// all twenty stream captures.
//
// The cost is that an admitted value can UNDERSTATE the window: a relation whose
// keys carry no order may have been destroyed more thoroughly and nothing can
// see it. `KeyShapeCoverage` is what makes that visible, and it is reported
// beside the value rather than folded into it.
func keyShapeAdmissible(s features.Set) (bool, string) {
	// Order matters: coverage is zero both when no relation could be measured
	// AND when nothing was deleted at all. Reporting the first cause for the
	// second case states a fact that does not exist, in a report whose whole
	// purpose is that a withheld value carries its reason.
	//
	// This gates on `deleted`, not `destroyed`. Gating on `destroyed` let every
	// truncate-only run — zero deletions — through to the messages below, which
	// name a deleted relation that does not exist.
	if ok, why := deleted(s); !ok {
		return false, why
	}
	if s.KeyShapeCoverage > 0 {
		return true, ""
	}
	return false, whyNoKeyShape(s)
}

// whyNoKeyShape names the cause, derived from the per-relation record rather
// than guessed. "Not computable" without a cause is the same dead end as a bare
// zero, and the two causes call for different responses: unordered keys are a
// permanent property of the schema, while an unobserved key range is a property
// of what else the window happened to contain.
func whyNoKeyShape(s features.Set) string {
	var relations, numeric, measurable int
	for _, d := range s.Destroyed {
		if d.RowsDeleted == 0 {
			continue // a truncate carries no keys; it is not a missing measurement
		}
		relations++
		if d.KeysNumeric {
			numeric++
			if d.ExtentObserved {
				measurable++
			}
		}
	}
	switch {
	case numeric == 0:
		return fmt.Sprintf("none of the %d relation(s) that lost rows had single numeric keys", relations)
	case measurable == 0:
		return fmt.Sprintf("the %d relation(s) with numeric keys were only ever seen through deletions, so their key range is a deletion artefact", numeric)
	default:
		return fmt.Sprintf("none of the %d relation(s) that lost rows had a usable key range", relations)
	}
}

// Range is the span of values the authored corpus covers for one feature.
type Range struct {
	Feature string  `json:"feature"`
	Min     float64 `json:"min"`
	Max     float64 `json:"max"`

	// Scenarios is how many authored scenarios contributed an admissible
	// value, so a range built from one scenario cannot be mistaken for a range
	// built from twenty. Inadmissible is how many were skipped: a corpus in
	// which most scenarios cannot compute a feature has not covered it.
	Scenarios    int `json:"scenarios"`
	Inadmissible int `json:"inadmissible"`
}

// Status is what a captured feature turned out to be.
type Status string

const (
	Within Status = "within"
	// Outside means the captured value lies beyond every authored value — a
	// discriminator tuned inside that range was tuned against traffic real
	// databases do not produce.
	Outside Status = "outside"
	// NotComputable means the capture could not produce evidence for this
	// feature. It is not a finding about the corpus and must never be read as
	// one.
	NotComputable Status = "not-computable"
	// NotCovered means the corpus has no admissible value to compare against.
	NotCovered Status = "not-covered"
	// SinglePoint means every admissible authored scenario produced the same
	// value, so the corpus has a point rather than a range. Landing on it is
	// not evidence of agreement with a range, and landing off it cannot be
	// expressed as a distance.
	SinglePoint Status = "single-point"
	// Saturated means the corpus range spans the feature's entire domain, so
	// no captured value can fall outside it. The comparison is not passing on
	// this feature — it is incapable of failing, which is a different thing and
	// must never be reported as agreement.
	Saturated Status = "saturated"
)

// Verdict is what captured traffic did against one range.
type Verdict struct {
	Feature string `json:"feature"`
	Status  Status `json:"status"`

	// No omitempty on the numbers. This is the one struct whose purpose is
	// telling absence from zero, and omitempty makes a genuine 0 serialise
	// identically to an absent field. corpus_min is 0 for several features on
	// the real corpus, so it would disappear exactly where it matters.
	Captured float64 `json:"captured"`
	Min      float64 `json:"corpus_min"`
	Max      float64 `json:"corpus_max"`
	Reason   string  `json:"reason,omitempty"`

	// Distance is how far outside, as a multiple of the corpus range, so that
	// "slightly outside" and "an order of magnitude outside" are not the same
	// finding — the first is a fixture that could be widened, the second is a
	// corpus describing something else entirely.
	//
	// It is only ever set on an Outside verdict, and a zero-width range cannot
	// reach one: SinglePoint is decided first. An earlier version documented a
	// negative sentinel for that case and kept a report branch to print it; both
	// were unreachable, so both are gone.
	Distance float64 `json:"distance"`
}

// Ranges summarises what the authored corpus covers, skipping scenarios in
// which a feature is not evidence.
func Ranges(corpus map[string]features.Set) map[string]Range {
	out := map[string]Range{}
	for _, c := range comparables {
		r := Range{Feature: c.name}
		for _, s := range corpus {
			if ok, _ := c.admit(s); !ok {
				r.Inadmissible++
				continue
			}
			v := c.value(s)
			if r.Scenarios == 0 {
				r.Min, r.Max = v, v
			} else if v < r.Min {
				r.Min = v
			} else if v > r.Max {
				r.Max = v
			}
			r.Scenarios++
		}
		out[c.name] = r
	}
	return out
}

// Compare reports where captured traffic falls outside what the corpus covers.
//
// The question is not whether the numbers differ — they will, and that means
// nothing. It is whether captured traffic produces values the authored fixtures
// never reach.
func Compare(captured features.Set, corpus map[string]features.Set) []Verdict {
	ranges := Ranges(corpus)

	out := make([]Verdict, 0, len(comparables))
	for _, c := range comparables {
		v := Verdict{Feature: c.name}

		if ok, why := c.admit(captured); !ok {
			v.Status, v.Reason = NotComputable, why
			out = append(out, v)
			continue
		}
		r := ranges[c.name]
		if r.Scenarios == 0 {
			v.Status = NotCovered
			v.Captured = c.value(captured)
			v.Reason = fmt.Sprintf("no authored scenario produced an admissible %s", c.name)
			out = append(out, v)
			continue
		}

		v.Captured, v.Min, v.Max = c.value(captured), r.Min, r.Max
		if r.Min == r.Max {
			v.Status = SinglePoint
			v.Reason = fmt.Sprintf("all %d admissible scenarios produced %g, so the corpus has a point rather than a range", r.Scenarios, r.Min)
			out = append(out, v)
			continue
		}
		if c.bounded && r.Min <= c.lo && r.Max >= c.hi {
			v.Status = Saturated
			v.Reason = fmt.Sprintf("the corpus spans the whole %g..%g domain, so no captured value can fall outside it", c.lo, c.hi)
			out = append(out, v)
			continue
		}
		switch {
		case v.Captured < r.Min:
			v.Status = Outside
			v.Distance = distance(r.Min-v.Captured, r.Max-r.Min)
		case v.Captured > r.Max:
			v.Status = Outside
			v.Distance = distance(v.Captured-r.Max, r.Max-r.Min)
		default:
			v.Status = Within
		}
		out = append(out, v)
	}

	rank := map[Status]int{Outside: 0, Saturated: 1, SinglePoint: 2, NotComputable: 3, NotCovered: 4, Within: 5}
	sort.SliceStable(out, func(i, j int) bool {
		if rank[out[i].Status] != rank[out[j].Status] {
			return rank[out[i].Status] < rank[out[j].Status]
		}
		return out[i].Distance > out[j].Distance
	})
	return out
}

// distance expresses a miss as a multiple of the corpus range. width is always
// positive here — a zero-width range is decided as SinglePoint before any call.
func distance(by, width float64) float64 {
	// Two decimals for the common case, but a miss smaller than half a percent
	// of the corpus width rounds to zero, and "0x that range beyond it" reads as
	// no miss at all. Returning a constant floor instead would conflate misses
	// that differ by an order of magnitude — 0.001 and 0.009 of a range both
	// became 0.01 — in the field whose stated purpose is that those are
	// different findings. So add precision rather than a floor.
	ratio := by / width
	for _, places := range []float64{100, 1e4, 1e6, 1e8} {
		if d := float64(int64(ratio*places+0.5)) / places; d != 0 {
			return d
		}
	}
	return ratio
}

// Report renders the comparison for a human.
func Report(verdicts []Verdict, corpus map[string]features.Set) string {
	var b strings.Builder
	ranges := Ranges(corpus)

	var outside, blind int
	for _, v := range verdicts {
		switch v.Status {
		case Outside:
			outside++
			fmt.Fprintf(&b, "> OUTSIDE   %-18s captured %-9.4g corpus %g..%g  (%.3gx that range beyond it)\n",
				v.Feature, v.Captured, v.Min, v.Max, v.Distance)
		case NotComputable:
			blind++
			fmt.Fprintf(&b, "  no data   %-18s not computable from this capture: %s\n", v.Feature, v.Reason)
		case Saturated:
			blind++
			fmt.Fprintf(&b, "  vacuous   %-18s captured %-9.4g %s\n", v.Feature, v.Captured, v.Reason)
		case SinglePoint:
			blind++
			fmt.Fprintf(&b, "  no range  %-18s captured %-9.4g %s\n", v.Feature, v.Captured, v.Reason)
		case NotCovered:
			blind++
			fmt.Fprintf(&b, "  no range  %-18s captured %-9.4g but %s\n", v.Feature, v.Captured, v.Reason)
		default:
			fmt.Fprintf(&b, "  within    %-18s captured %-9.4g corpus %g..%g (%d scenarios)\n",
				v.Feature, v.Captured, v.Min, v.Max, ranges[v.Feature].Scenarios)
		}
	}

	compared := len(verdicts) - blind
	fmt.Fprintf(&b, "\n%d of %d features compared", compared, len(verdicts))
	if blind > 0 {
		fmt.Fprintf(&b, "; %d could not be", blind)
	}
	fmt.Fprintf(&b, ".\n")

	switch {
	case compared == 0:
		fmt.Fprintf(&b, "Nothing was compared, so this run says nothing about the corpus either way.\n")
	case outside == 0:
		fmt.Fprintf(&b, "All %d of the %d features fall inside the range the authored corpus covers.\n",
			compared, len(verdicts))
	default:
		fmt.Fprintf(&b, "%d of the %d compared fall outside the authored range. A discriminator tuned\n"+
			"inside that range has been tuned against traffic real databases do not produce.\n", outside, compared)
	}
	if blind > 0 {
		fmt.Fprintf(&b, "The features that could not be compared are not evidence of agreement.\n")
	}
	return b.String()
}
