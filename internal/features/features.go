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

	// Proportion is the largest share of any single relation removed, over the
	// window of transactions supplied.
	//
	// The denominator is history-free — a table size is a catalog read — but
	// the numerator is not: the same nightly job measured over ten nights
	// reports ten times what it reports over one. A proportion is a statement
	// about a window, and comparing two of them is only meaningful when the
	// windows match.
	//
	// The design calls this the primary signal and the ledger's own builder
	// records table sizes for it, and it was nonetheless absent from the first
	// feature set — which made a documented conclusion false. It needs a table
	// size, which is a catalog read rather than a learned baseline, so unlike
	// every history-dependent feature it is available on a source's first day.
	Proportion float64 `json:"proportion"`

	// ProportionKnown is true only when EVERY destroyed relation had a known
	// size. It previously meant "any", which is a different and much weaker
	// claim: deleting one row of a sized relation and five thousand rows of an
	// unsized one reported 0.001 as confident. That is the inversion this field
	// exists to prevent, one level up.
	ProportionKnown bool `json:"proportion_known"`

	// ProportionCoverage is the share of destroyed relations whose size was
	// known, so a consumer can tell "all denominators resolved" from "some".
	// A proportion computed over half the relations is not wrong, but it is a
	// statement about half the relations.
	ProportionCoverage float64 `json:"proportion_coverage"`

	Deletes   int `json:"deletes"`
	Inserts   int `json:"inserts"`
	Updates   int `json:"updates"`
	Truncates int `json:"truncates"`

	// DestructiveShare is deletes and truncates over all changes. A migration
	// backfill is entirely updates, and a feature that sums all operations
	// would treat it as though it had removed something.
	DestructiveShare float64 `json:"destructive_share"`

	Relations []string `json:"relations"`

	// Destroyed is the per-relation breakdown, which is what a finding reports.
	//
	// Aggregates over a window are how a finding ends up making claims that are
	// simply wrong: summing deleted rows with truncated relations produced "4
	// rows removed" for four relations holding 8,580, and a single window-level
	// proportion says nothing about which table it belongs to. The design's
	// Finding schema (§6.6) specifies a per-table array for this reason and the
	// first implementation shipped without one.
	Destroyed []RelationDestruction `json:"destroyed"`

	// DestroyedRelations is the relations that actually lost rows, as opposed to
	// Relations, which is every relation the window touched at all. A finding
	// that reports the second as the first names the attacker's own ransom-note
	// table as a victim, and inflates every "N relations" count it prints.
	DestroyedRelations []string `json:"destroyed_relations"`

	// UnrefilledRelations is the destroyed relations that were NOT repopulated.
	// A suppressor must consult this rather than a window-level average: without
	// it, a reload of ANY table vouches for destruction of every other.
	UnrefilledRelations []string `json:"unrefilled_relations"`

	RelationSet  string `json:"relation_set"`
	RelationsHit int    `json:"relations_hit"`

	// Quantisation. A batched maintenance job commits transactions of one size
	// repeatedly with a single partial remainder; an ad-hoc deletion commits
	// one transaction of an arbitrary count.
	ModalSize int `json:"modal_size"`

	// MaxDestructive is the largest number of destructive changes in any one
	// transaction.
	//
	// A ceiling has to be compared against the largest thing, not the average
	// one. Comparing a mean let a single ten-thousand-row transaction hide
	// among nine hundred one-row transactions and pass a ceiling of twenty.
	MaxDestructive int     `json:"max_destructive_transaction"`
	ModalShare     float64 `json:"modal_share"`
	DistinctSizes  int     `json:"distinct_sizes"`

	// Key shape. Assumption: keys are numeric and ordered. NumericKeys records
	// whether that held, because on a UUID key neither of the next two means
	// anything — which is the whole reason ben-07 exists.
	NumericKeys bool `json:"numeric_keys"`

	// CompositeKeys records that at least one relation was keyed on more than
	// one column.
	//
	// Without it, a composite key reported exactly what a UUID key reports —
	// numeric_keys false, extent and density zero — and those zeros were
	// documented as meaning "the keys carry no order". For a composite key they
	// mean the opposite: the keys may be perfectly ordered and this code cannot
	// say which column orders them. Composite keys are the norm on partitioned
	// and multi-tenant tables, so conflating the two was a live misreading, not
	// a hypothetical one.
	CompositeKeys bool    `json:"composite_keys"`
	PrefixExtent  float64 `json:"prefix_extent"`
	KeyDensity    float64 `json:"key_density"`

	// RefillRatio is how much of what was DELETED came back, per relation. A
	// true ratio: a handful of decoy rows scores near zero against a large
	// deletion.
	RefillRatio float64 `json:"refill_ratio"`

	// RefillAfterTruncate is presence, not a ratio, and is separate for that
	// reason.
	//
	// A truncate carries no row count, so there is no denominator and no honest
	// ratio to compute. Folding it into RefillRatio made three single-row
	// decoy inserts score identically to a five-thousand-row reload, while the
	// field's own comment still promised that decoys could not fake it. Keeping
	// it separate makes the weakness visible instead of hiding it inside a
	// number that looks stronger than it is.
	//
	// It is evadable by one row per relation. Weigh it accordingly.
	RefillAfterTruncate bool `json:"refill_after_truncate"`

	// ExtentObserved records whether EVERY relation that was deleted from had
	// its key space seen through something other than a deletion.
	//
	// It was previously a single flag set by any non-delete anywhere in the
	// run, so one insert into an unrelated table made it true while the deleted
	// relations remained unobserved. It exists to stop a consumer trusting a
	// prefix extent of 1.0 that is an artefact of only ever having seen
	// deletions, and in that form it did the opposite.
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

// RelationDestruction is what happened to one relation.
type RelationDestruction struct {
	Relation string `json:"relation"`

	RowsDeleted int  `json:"rows_deleted"`
	Truncated   bool `json:"truncated"`

	// TableSize is the denominator, and SizeKnown says whether there was one. A
	// zero size with SizeKnown false is an unresolved denominator, not an empty
	// table, and the two must never be collapsed: a stream carries no catalog, so
	// the unresolved case is the common one.
	TableSize int  `json:"table_size"`
	SizeKnown bool `json:"size_known"`

	// Proportion is meaningful only when SizeKnown. A truncate removes every row
	// but carries no count, so its proportion is 1 when the size is known and
	// undefined otherwise.
	Proportion float64 `json:"proportion"`

	// Refilled reports whether this relation was repopulated after its own
	// destruction. Per-relation, because a reload of one relation says nothing
	// about another — a window-level answer let a decoy INSERT veto a finding.
	Refilled bool `json:"refilled"`
}

// Compute derives the feature set from committed transactions.
//
// tables carries known row counts keyed "schema.table", and may be nil. A row
// count without a denominator is not a signal, so proportion is reported as
// unavailable rather than as zero when the denominator is missing.
func Compute(envelopes []evidence.Envelope, tables map[string]int) Set {
	var s Set
	s.Transactions = len(envelopes)
	if len(envelopes) == 0 {
		return s
	}

	// Order-dependent features are computed in COMMIT order, never in delivery
	// order. "Delete then refill" is a claim about order, so it needs one — but
	// this package's contract is that a feature set is a pure function of the
	// evidence and replays identically however the envelopes arrive. Reading
	// slice position would satisfy the first and break the second, which is the
	// same defect that once made `span` report a negative value on a shuffled
	// replay. The package's own permutation test catches it, and did.
	//
	// Ties break on Commit.Ordinal, not on stability. Two transactions committing
	// in the same microsecond are common, and a stable sort resolves them by
	// INPUT order — which is delivery order, exactly what this is avoiding. The
	// ordinal is intrinsic to the evidence, so the result is the same whichever
	// way the envelopes arrived.
	ordered := make([]evidence.Envelope, len(envelopes))
	copy(ordered, envelopes)
	sort.SliceStable(ordered, func(i, j int) bool {
		a, b := ordered[i].CommitTime.Time(), ordered[j].CommitTime.Time()
		if !a.Equal(b) {
			return a.Before(b)
		}
		return ordered[i].Commit.Ordinal < ordered[j].Commit.Ordinal
	})
	envelopes = ordered

	relations := map[string]struct{}{}
	days := map[string]struct{}{}
	deletedPerRelation := map[string]int{}
	insertedPerRelation := map[string]int{}
	truncatedPerRelation := map[string]bool{}

	// Inserts counted only from a relation's FIRST destructive change onward.
	// "Delete then refill" is a claim about ORDER, and dividing window totals
	// made it order-blind: insert traffic that happened hours BEFORE an attack
	// counted as refilling it.
	destroyedYet := map[string]bool{}
	insertedAfterDestruction := map[string]int{}

	// Key extremes, per relation, so extent is measured against the relation's
	// own key space rather than a global one.
	minKey := map[string]int64{}
	maxKey := map[string]int64{}
	maxSeen := map[string]int64{}
	sawNonNumeric := false
	sawNumeric := false
	sawComposite := false
	nonDeleteKeys := map[string]struct{}{}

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
				destroyedYet[rel] = true
			case evidence.OpInsert:
				s.Inserts++
				insertedPerRelation[rel]++
				if destroyedYet[rel] {
					insertedAfterDestruction[rel]++
				}
			case evidence.OpUpdate:
				s.Updates++
			case evidence.OpTruncate:
				s.Truncates++
				destructiveHere++
				truncatedPerRelation[rel] = true
				destroyedYet[rel] = true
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
					nonDeleteKeys[rel] = struct{}{}
				}
				if c.Operation == evidence.OpDelete {
					if cur, seen := minKey[rel]; !seen || k < cur {
						minKey[rel] = k
					}
					if cur, seen := maxKey[rel]; !seen || k > cur {
						maxKey[rel] = k
					}
				}
			} else if len(c.Key) > 1 {
				sawComposite = true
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
	for _, n := range sizes {
		if n > s.MaxDestructive {
			s.MaxDestructive = n
		}
	}
	s.CompositeKeys = sawComposite
	s.NumericKeys = sawNumeric && !sawNonNumeric && !sawComposite
	if s.NumericKeys {
		s.PrefixExtent, s.KeyDensity = keyShape(minKey, maxKey, maxSeen, deletedPerRelation)
	}
	s.RefillRatio = refill(deletedPerRelation, insertedAfterDestruction)
	s.RefillAfterTruncate = refillAfterTruncate(truncatedPerRelation, insertedAfterDestruction)

	for rel := range deletedPerRelation {
		s.DestroyedRelations = append(s.DestroyedRelations, rel)
	}
	for rel := range truncatedPerRelation {
		if deletedPerRelation[rel] == 0 {
			s.DestroyedRelations = append(s.DestroyedRelations, rel)
		}
	}
	sort.Strings(s.DestroyedRelations)
	s.UnrefilledRelations = unrefilled(deletedPerRelation, truncatedPerRelation, insertedAfterDestruction)

	unrefilledSet := map[string]bool{}
	for _, rel := range s.UnrefilledRelations {
		unrefilledSet[rel] = true
	}
	for _, rel := range s.DestroyedRelations {
		d := RelationDestruction{
			Relation:    rel,
			RowsDeleted: deletedPerRelation[rel],
			Truncated:   truncatedPerRelation[rel],
			Refilled:    !unrefilledSet[rel],
		}
		if size, ok := tables[rel]; ok && size > 0 {
			d.TableSize, d.SizeKnown = size, true
			switch {
			case d.Truncated:
				// A truncate removes everything and carries no row count.
				d.Proportion = 1
			default:
				d.Proportion = round(float64(d.RowsDeleted) / float64(size))
				if d.Proportion > 1 {
					d.Proportion = 1
				}
			}
		}
		s.Destroyed = append(s.Destroyed, d)
	}
	s.Proportion, s.ProportionKnown, s.ProportionCoverage = proportion(deletedPerRelation, truncatedPerRelation, tables)

	// Every deleted relation must have been observed some other way, or the
	// extent of at least one of them is a deletion artefact.
	s.ExtentObserved = len(deletedPerRelation) > 0
	for rel := range deletedPerRelation {
		if _, seen := nonDeleteKeys[rel]; !seen {
			s.ExtentObserved = false
			break
		}
	}
	s.DistinctDays = len(days)
	s.MedianGap = medianGap(envelopes)

	// From the earliest and latest commit times rather than the first and last
	// elements. Commit time governs ordering, and reading slice position made
	// the feature a function of delivery sequence: a shuffled replay reported a
	// negative span, silently, which contradicts this package's own claim to be
	// a pure function of the evidence.
	first, last := envelopes[0].CommitTime.Time(), envelopes[0].CommitTime.Time()
	for _, e := range envelopes {
		at := e.CommitTime.Time()
		if at.Before(first) {
			first = at
		}
		if at.After(last) {
			last = at
		}
	}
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
//
// Truncated relations are NOT included, and this comment previously claimed the
// opposite. The signature takes `deleted, inserted`; truncates are never passed
// in. Measured on the corpus, the blindness the old text described as fixed is
// real for this feature: `ben-11-etl-reload-same-transaction` (6 truncates, 5053
// inserts) and `mal-04-truncate-several` (4 truncates, 0 inserts) both report a
// refill ratio of 0.
//
// The separation between those two scenarios is real, but it is carried by
// RefillAfterTruncate — true, true, false across ben-11, ben-12 and mal-04 — which
// was deliberately pulled out into its own field because a truncated relation's
// removed count is unknowable from the stream, so a ratio cannot be formed for
// it. The conclusion in the old comment was right; the mechanism it named was not,
// and it was not updated when the field was split out.
//
// Consequence for callers: this value is UNDEFINED, not zero, when nothing was
// deleted. internal/capture gates on that.
// It is the MINIMUM across destroyed relations, not the mean. A mean lets one
// small well-refilled relation vouch for a large unrefilled one: measured, a
// scratch table with 1 delete and 2 inserts (ratio 2.0) beside 95,000 deletes
// from an unrefilled orders table averaged to exactly 1.00 and read as a clean
// reload. Suppression requires every destroyed relation to be explained, so the
// weakest link is the only honest summary.
//
// Only inserts at or after a relation's FIRST deletion count. Dividing window
// totals made the feature order-blind, so ordinary insert traffic occurring
// BEFORE an attack counted as refilling it: measured on mix-01, which destroys
// 96.7% of a table, 165 rows of ordinary business traffic prepended two hours
// earlier moved the ratio from 0.621 to 0.905 and flipped a graded true positive
// to suppressed.
func refill(deleted, insertedAfterFirstDelete map[string]int) float64 {
	lowest := -1.0
	for rel, d := range deleted {
		if d == 0 {
			continue
		}
		r := float64(insertedAfterFirstDelete[rel]) / float64(d)
		if lowest < 0 || r < lowest {
			lowest = r
		}
	}
	if lowest < 0 {
		return 0
	}
	return round(lowest)
}

// unrefilled names the destroyed relations that were NOT meaningfully repopulated.
//
// This is what a suppressor must consult. A window-level boolean or average says
// nothing about WHICH relations were explained, and a discriminator that vetoes a
// finding without knowing that is defeated by one INSERT into any table at all.
func unrefilled(deleted map[string]int, truncated map[string]bool, insertedAfter map[string]int) []string {
	var out []string
	for rel, d := range deleted {
		if d == 0 {
			continue
		}
		// Same bar as the refill discriminator uses to call something a reload.
		if float64(insertedAfter[rel])/float64(d) < refillIsAReload {
			out = append(out, rel)
		}
	}
	for rel := range truncated {
		// A truncate carries no row count, so presence is all there is.
		if insertedAfter[rel] == 0 {
			out = append(out, rel)
		}
	}
	sort.Strings(out)
	return dedupe(out)
}

// refillIsAReload is the ratio at or above which a relation counts as reloaded.
// It lives here rather than in the rule stage because `unrefilled` and the rule
// must agree: two thresholds for one question is how a relation ends up both
// "unrefilled" and "explained by refill".
const refillIsAReload = 0.9

func dedupe(in []string) []string {
	if len(in) < 2 {
		return in
	}
	out := in[:1]
	for _, v := range in[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}

// refillAfterTruncate reports whether every truncated relation was written to
// again. Presence, because a truncate carries no row count and there is nothing
// honest to divide by.
func refillAfterTruncate(truncated map[string]bool, inserted map[string]int) bool {
	if len(truncated) == 0 {
		return false
	}
	for rel := range truncated {
		if inserted[rel] == 0 {
			return false
		}
	}
	return true
}

// proportion reports the largest share of any single relation removed.
//
// The maximum rather than the mean: an attack that takes one table entirely
// while touching five others lightly is not nine percent destructive, and a
// mean would report it that way.
//
// A truncated relation counts as all of it, which is what a truncate does.
func proportion(deleted map[string]int, truncated map[string]bool, tables map[string]int) (value float64, allKnown bool, coverage float64) {
	// Every relation something was destroyed in needs a denominator, and the
	// two paths must agree on what a usable one is. They previously did not: a
	// size of zero made a truncate report "100% removed, known" and a delete
	// report "unavailable".
	destroyed := map[string]struct{}{}
	for rel := range deleted {
		destroyed[rel] = struct{}{}
	}
	for rel := range truncated {
		destroyed[rel] = struct{}{}
	}
	if len(destroyed) == 0 {
		return 0, false, 0
	}

	usable := func(rel string) bool {
		size, ok := tables[rel]
		return ok && size > 0
	}

	resolved := 0
	worst := 0.0
	for rel := range destroyed {
		if !usable(rel) {
			continue
		}
		resolved++
		if truncated[rel] {
			worst = 1 // a truncate removes all of it
			continue
		}
		if share := float64(deleted[rel]) / float64(tables[rel]); share > worst {
			worst = share
		}
	}

	if resolved == 0 {
		return 0, false, 0
	}
	if worst > 1 {
		worst = 1
	}
	return round(worst), resolved == len(destroyed), round(float64(resolved) / float64(len(destroyed)))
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

	// Sort the commit times before differencing them.
	//
	// A previous change fixed exactly this defect in SpanSeconds and claimed in
	// its commit message to have fixed it here too. It had not, and half a fix
	// is worse than none, because the message became the record that it was
	// handled. Reading slice position made a shuffled replay report a NEGATIVE
	// median gap, silently — and this feature is the top-ranked difference in
	// two of the pairs the design draws conclusions from.
	times := make([]float64, len(envelopes))
	for i, e := range envelopes {
		times[i] = float64(e.CommitTime.Time().UnixNano())
	}
	sort.Float64s(times)

	gaps := make([]float64, 0, len(times)-1)
	for i := 1; i < len(times); i++ {
		gaps = append(gaps, (times[i]-times[i-1])/1e9)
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
