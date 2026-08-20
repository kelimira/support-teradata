// Package features computes a description of what a set of committed
// transactions did.
//
// It deliberately contains no thresholds, no rules and no verdicts. The purpose
// at this stage is to answer whether the corpus's hard pairs differ at all, and
// on which measure — an analysis, not a detector. Choosing thresholds before
// seeing the distributions is how the prototype arrived at a hardcoded fifty.
//
// Every feature here is computed from envelopes alone. Nothing consults a
// catalog, a clock or a network, so a feature set is a pure function of the
// evidence and replays identically.
package features

import (
	"sort"
	"strconv"
	"strings"

	"github.com/kelimira/quell/internal/evidence"
)

// Set is what a run of transactions looked like.
type Set struct {
	Transactions int `json:"transactions"`

	Deletes   int `json:"deletes"`
	Inserts   int `json:"inserts"`
	Updates   int `json:"updates"`
	Truncates int `json:"truncates"`

	// DestructiveShare is deletes and truncates over all changes. A migration
	// backfill is entirely updates, and a feature that sums all operations
	// would treat it as though it had removed something.
	DestructiveShare float64 `json:"destructive_share"`

	Relations    []string `json:"relations"`
	RelationSet  string   `json:"relation_set"`
	RelationsHit int      `json:"relations_hit"`

	// Quantisation. A batched maintenance job commits transactions of one size
	// repeatedly with a single partial remainder; an ad-hoc deletion commits
	// one transaction of an arbitrary count.
	ModalSize     int     `json:"modal_size"`
	ModalShare    float64 `json:"modal_share"`
	DistinctSizes int     `json:"distinct_sizes"`

	// Key shape. Assumption: keys are numeric and ordered. NumericKeys records
	// whether that held, because on a UUID key neither of the next two means
	// anything — which is the whole reason ben-07 exists.
	NumericKeys  bool    `json:"numeric_keys"`
	PrefixExtent float64 `json:"prefix_extent"`
	KeyDensity   float64 `json:"key_density"`

	// Refill. An ETL reload empties a relation and puts it back; destruction
	// does not. Measured as a ratio rather than a presence, so a handful of
	// decoy rows cannot fake it.
	RefillRatio float64 `json:"refill_ratio"`

	// ExtentObserved records whether the relation's key space was ever seen
	// through something other than a deletion.
	//
	// Prefix extent compares the highest deleted key against the highest key
	// known for the relation, and when a job only ever deletes, those are the
	// same number — so a purge that removes an old contiguous block reports an
	// extent of one, exactly like a total deletion. The assumption is that the
	// relation's extent is observable, and it is not always true.
	ExtentObserved bool `json:"extent_observed"`

	// Cadence. Assumption: a scheduled job recurs, so it appears on several
	// days. A one-off migration does not, and must not be penalised for it.
	DistinctDays int     `json:"distinct_days"`
	SpanSeconds  float64 `json:"span_seconds"`
	MedianGap    float64 `json:"median_gap_seconds"`
}

// Compute derives the feature set from committed transactions.
func Compute(envelopes []evidence.Envelope) Set {
	var s Set
	s.Transactions = len(envelopes)
	if len(envelopes) == 0 {
		return s
	}

	relations := map[string]struct{}{}
	days := map[string]struct{}{}
	deletedPerRelation := map[string]int{}
	insertedPerRelation := map[string]int{}

	// Key extremes, per relation, so extent is measured against the relation's
	// own key space rather than a global one.
	minKey := map[string]int64{}
	maxKey := map[string]int64{}
	maxSeen := map[string]int64{}
	sawNonNumeric := false
	sawNumeric := false
	extentObserved := false

	var sizes []int
	var changes int

	for _, e := range envelopes {
		destructiveHere := 0
		for _, c := range e.Changes {
			changes++
			rel := c.Schema + "." + c.Table
			relations[rel] = struct{}{}

			switch c.Operation {
			case evidence.OpDelete:
				s.Deletes++
				destructiveHere++
				deletedPerRelation[rel]++
			case evidence.OpInsert:
				s.Inserts++
				insertedPerRelation[rel]++
			case evidence.OpUpdate:
				s.Updates++
			case evidence.OpTruncate:
				s.Truncates++
				destructiveHere++
			}

			// Track the key space from every operation, so extent compares a
			// deletion against keys the relation is known to reach — including
			// keys only ever seen on inserts.
			if k, ok := numericKey(c.Key); ok {
				sawNumeric = true
				if cur, seen := maxSeen[rel]; !seen || k > cur {
					maxSeen[rel] = k
				}
				if c.Operation != evidence.OpDelete {
					extentObserved = true
				}
				if c.Operation == evidence.OpDelete {
					if cur, seen := minKey[rel]; !seen || k < cur {
						minKey[rel] = k
					}
					if cur, seen := maxKey[rel]; !seen || k > cur {
						maxKey[rel] = k
					}
				}
			} else if len(c.Key) > 0 {
				sawNonNumeric = true
			}
		}
		if destructiveHere > 0 {
			sizes = append(sizes, destructiveHere)
		}
		days[e.CommitTime.String()[:10]] = struct{}{}
	}

	for rel := range relations {
		s.Relations = append(s.Relations, rel)
	}
	sort.Strings(s.Relations)
	s.RelationSet = strings.Join(s.Relations, ",")
	s.RelationsHit = len(s.Relations)

	if changes > 0 {
		s.DestructiveShare = round(float64(s.Deletes+s.Truncates) / float64(changes))
	}

	s.ModalSize, s.ModalShare, s.DistinctSizes = quantisation(sizes)
	s.NumericKeys = sawNumeric && !sawNonNumeric
	if s.NumericKeys {
		s.PrefixExtent, s.KeyDensity = keyShape(minKey, maxKey, maxSeen, deletedPerRelation)
	}
	s.RefillRatio = refill(deletedPerRelation, insertedPerRelation)
	s.ExtentObserved = extentObserved
	s.DistinctDays = len(days)
	s.MedianGap = medianGap(envelopes)

	first := envelopes[0].CommitTime.Time()
	last := envelopes[len(envelopes)-1].CommitTime.Time()
	s.SpanSeconds = round(last.Sub(first).Seconds())

	return s
}

// quantisation reports the modal destructive transaction size, the share of
// transactions at that size, and how many distinct sizes appeared.
//
// A batched job concentrates almost everything at one size with a single
// partial remainder. A throttled job has no mode. A single ad-hoc deletion has
// a mode of one transaction, which is why modal share alone is not enough and
// transaction count matters beside it.
func quantisation(sizes []int) (modal int, share float64, distinct int) {
	if len(sizes) == 0 {
		return 0, 0, 0
	}
	counts := map[int]int{}
	for _, n := range sizes {
		counts[n]++
	}
	best := 0
	for size, n := range counts {
		// Ties broken by the larger size, so the result does not depend on map
		// iteration order.
		if n > best || (n == best && size > modal) {
			best, modal = n, size
		}
	}
	return modal, round(float64(best) / float64(len(sizes))), len(counts)
}

// keyShape reports prefix extent and density, averaged over relations that were
// deleted from.
//
// Prefix extent is the measure the corpus showed to matter: density does not
// separate a nightly purge from a total deletion, because a purge removing a
// contiguous block and a deletion removing nearly everything both approach one.
// Where the deleted keys sit relative to the relation's own extent does
// separate them.
func keyShape(minKey, maxKey, maxSeen map[string]int64, deleted map[string]int) (extent, density float64) {
	var extents, densities []float64
	for rel, n := range deleted {
		lo, okLo := minKey[rel]
		hi, okHi := maxKey[rel]
		top, okTop := maxSeen[rel]
		if !okLo || !okHi || !okTop || top <= 0 {
			continue
		}
		extents = append(extents, float64(hi)/float64(top))
		if span := hi - lo + 1; span > 0 {
			densities = append(densities, float64(n)/float64(span))
		}
	}
	return round(mean(extents)), round(mean(densities))
}

// refill reports how much of what was removed came back, per relation.
//
// A ratio rather than a presence: a handful of decoy rows inserted to imitate
// a reload should not satisfy it.
func refill(deleted, inserted map[string]int) float64 {
	var ratios []float64
	for rel, d := range deleted {
		if d == 0 {
			continue
		}
		ratios = append(ratios, float64(inserted[rel])/float64(d))
	}
	return round(mean(ratios))
}

func numericKey(key map[string]*string) (int64, bool) {
	if len(key) != 1 {
		return 0, false
	}
	for _, v := range key {
		if v == nil {
			return 0, false
		}
		n, err := strconv.ParseInt(*v, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	}
	return 0, false
}

// medianGap is the middle interval between commits.
//
// It is the only measure separating a right-to-erasure queue from an attacker
// destroying one tenant's data — and it is also the measure an attacker removes
// for free by pacing the work over days. Reported so that dependence on it is
// visible rather than implied.
func medianGap(envelopes []evidence.Envelope) float64 {
	if len(envelopes) < 2 {
		return 0
	}
	gaps := make([]float64, 0, len(envelopes)-1)
	for i := 1; i < len(envelopes); i++ {
		gaps = append(gaps, envelopes[i].CommitTime.Time().Sub(envelopes[i-1].CommitTime.Time()).Seconds())
	}
	sort.Float64s(gaps)
	return round(gaps[len(gaps)/2])
}

func mean(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum float64
	for _, x := range xs {
		sum += x
	}
	return sum / float64(len(xs))
}

// round keeps three decimals so the report is byte-stable across platforms and
// a float printed twice is the same string twice.
func round(f float64) float64 {
	return float64(int64(f*1000+0.5)) / 1000
}
