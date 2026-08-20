// Package enrich supplies the two things the change stream cannot: a denominator,
// and knowledge of data that left without leaving evidence.
//
// A row count without a table size is not a signal. 400,000 rows deleted is 92%
// of one table and 0.4% of another, and those are entirely different findings.
// Measured across twenty captures of real traffic, `proportion` — the feature the
// design names as its primary signal — was not computable on a single one of
// them, because a replication stream carries no catalog. This package is what
// makes it computable, which puts it on the critical path rather than beside it.
//
// The second job is subtler and is the reason this package reports a third
// outcome rather than a number. PostgreSQL does not replicate DDL and the logical
// replication protocol has no DDL message type, so a dropped partition removes
// every row of a table and produces ZERO events (measured:
// scripts/probe-partition-visibility.sql, 190 rows to 0). Sampling table size
// notices that; the stream cannot. Absence of evidence and evidence of absence
// are otherwise indistinguishable, and one of them is an attack.
package enrich

import (
	"fmt"
	"sort"
)

// Snapshot is table sizes as of one sampling instant.
//
// Sizes are ESTIMATES, from pg_class.reltuples or pg_stat_user_tables.n_live_tup.
// That is a deliberate choice rather than a compromise: an exact count is a full
// scan on a large table, which is an expensive operation to trigger on a
// production database on a schedule. Proportion needs to be right to within a few
// percent, not exact.
//
// The consequence is that every comparison here has to tolerate noise, and the
// tolerance has to be explicit rather than implied — see CollapseThreshold.
type Snapshot struct {
	// Rows is keyed by qualified relation name, "schema.table".
	Rows map[string]int64

	// Sampled records when this was taken, as the caller's monotonic sequence
	// rather than a wall clock, so a snapshot replays identically. Enrichment is
	// the one stage that legitimately consults the outside world, and that is
	// exactly why its output must still be replayable.
	Sequence int64
}

// Outcome is what comparing two snapshots against observed events concluded for
// one relation.
type Outcome string

const (
	// Accounted: the size change is explained by changes the stream carried.
	Accounted Outcome = "accounted"

	// UnexplainedCollapse: the relation lost rows that no event accounts for.
	// This is the DDL blind spot — a dropped or detached partition, a dropped
	// table, a TRUNCATE that never reached the slot. Reported as an observation
	// with an explicit gap and NEVER as a detection, because the stream saw
	// nothing to detect.
	UnexplainedCollapse Outcome = "unexplained_collapse"

	// Grew: the relation is larger. Not interesting on its own, recorded so that
	// "no row" and "no change" are distinguishable.
	Grew Outcome = "grew"

	// Unknown: one of the two snapshots had no size for this relation, so no
	// comparison is possible. Distinct from "no change" — a relation that
	// appeared or vanished from the catalog between samples is not a relation
	// that held steady.
	Unknown Outcome = "unknown"
)

// Delta is the per-relation result of a comparison.
type Delta struct {
	Relation string  `json:"relation"`
	Outcome  Outcome `json:"outcome"`

	Before int64 `json:"before"`
	After  int64 `json:"after"`

	// ObservedRemoved is how many rows the stream said were removed.
	ObservedRemoved int64 `json:"observed_removed"`

	// Unexplained is rows that left with no event to account for them. Zero
	// unless Outcome is UnexplainedCollapse.
	Unexplained int64 `json:"unexplained"`

	// Reason is why this outcome was reached, carried on every Delta including
	// the uninteresting ones. A conclusion without its reason is the dead end
	// this project keeps rediscovering.
	Reason string `json:"reason"`
}

// CollapseThreshold is the fraction of a relation that, if it vanishes
// unexplained, is reported. At or above this fraction fires; below it does not.
//
// "At or above" deliberately matches rules.Config.ProportionThreshold, which also
// fires at exactly its value. Two thresholds in one product that disagree at the
// boundary is a trap for whoever re-fits either of them.
//
// It exists because sizes are estimates. pg_class.reltuples is refreshed by
// ANALYZE and by autovacuum, so it drifts from the true count between refreshes,
// and a naive comparison would report a collapse every time the statistics
// updated. The value is a starting point rather than a measured constant: it has
// NOT been fitted against observed reltuples drift on a real database, and doing
// so is the obvious next measurement.
//
// Deliberately not smaller. A false "data vanished silently" is a serious cry of
// wolf — it says the product's own sensor is blind — and the failure it guards
// against, a dropped partition, removes a large fraction by construction rather
// than a marginal one.
const CollapseThreshold = 0.10

// Compare reports, per relation, whether the size change is explained by the
// events the stream carried.
//
// observedRemoved is deletes plus truncated rows per relation, as counted from
// the envelopes between the two snapshots. A truncate carries no row count, so a
// caller that saw one should pass the before-size for that relation: a truncate
// removes everything, and passing zero would make a fully-explained truncate look
// like a silent collapse.
func Compare(before, after Snapshot, observedRemoved map[string]int64) []Delta {
	relations := map[string]bool{}
	for rel := range before.Rows {
		relations[rel] = true
	}
	for rel := range after.Rows {
		relations[rel] = true
	}
	for rel := range observedRemoved {
		relations[rel] = true
	}

	var out []Delta
	for rel := range relations {
		b, hadBefore := before.Rows[rel]
		a, hadAfter := after.Rows[rel]
		observed := observedRemoved[rel]

		d := Delta{Relation: rel, Before: b, After: a, ObservedRemoved: observed}

		switch {
		case hadBefore && !hadAfter:
			// The relation was there and is not. That is not an unmeasurable
			// comparison -- it is the strongest possible collapse, and it is the
			// shape the design calls the attacker's free path: DROP TABLE
			// replicates nothing at all.
			//
			// Reported as Unknown before, and Unknown has no consumer, so a
			// dropped table produced "nothing was destroyed in this window" and
			// exit 0 -- the exact sentence the third outcome exists to replace.
			lost := b - observed
			if lost <= 0 {
				d.Outcome = Accounted
				d.Reason = fmt.Sprintf("the relation is gone, and the stream carried %d removal(s), which accounts for its %d row(s)", observed, b)
				break
			}
			d.Outcome = UnexplainedCollapse
			d.After = 0
			d.Unexplained = lost
			d.Reason = fmt.Sprintf("the relation held %d row(s) and is no longer in the catalog; the stream carried %d removal(s), so %d row(s) went with it and no event explains them",
				b, observed, lost)
		case !hadBefore:
			d.Outcome = Unknown
			d.Reason = "the relation was not in the earlier sample, so there is no size to compare against"
		case a > b:
			d.Outcome = Grew
			d.Reason = fmt.Sprintf("grew by %d rows", a-b)
		default:
			lost := b - a
			unexplained := lost - observed

			// b cannot be zero below: a <= b is guaranteed by the Grew case, so
			// b == 0 forces a == 0 and lost == 0, and observed is a count, so
			// unexplained <= 0 and the first arm takes it. An explicit
			// divide-by-zero guard here was unreachable and has been removed
			// rather than left as dead code describing an impossible state.
			switch {
			case unexplained <= 0:
				d.Outcome = Accounted
				d.Reason = fmt.Sprintf("%d rows left, and the stream carried %d removals, which accounts for it", lost, observed)
			case float64(unexplained)/float64(b) < CollapseThreshold:
				d.Outcome = Accounted
				d.Reason = fmt.Sprintf("%d rows unaccounted for, %.1f%% of the relation, within the %.0f%% tolerance for estimated sizes",
					unexplained, float64(unexplained)/float64(b)*100, CollapseThreshold*100)
			default:
				d.Outcome = UnexplainedCollapse
				d.Unexplained = unexplained
				d.Reason = fmt.Sprintf("%d rows left with only %d accounted for by the stream; %d rows (%.1f%% of the relation) vanished with no event to explain them",
					lost, observed, unexplained, float64(unexplained)/float64(b)*100)
			}
		}
		out = append(out, d)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Outcome != out[j].Outcome {
			return rank(out[i].Outcome) < rank(out[j].Outcome)
		}
		if out[i].Unexplained != out[j].Unexplained {
			return out[i].Unexplained > out[j].Unexplained
		}
		return out[i].Relation < out[j].Relation
	})
	return out
}

func rank(o Outcome) int {
	switch o {
	case UnexplainedCollapse:
		return 0
	case Unknown:
		return 1
	case Accounted:
		return 2
	default:
		return 3
	}
}

// Collapses returns only the relations that lost rows nothing accounts for.
func Collapses(deltas []Delta) []Delta {
	var out []Delta
	for _, d := range deltas {
		if d.Outcome == UnexplainedCollapse {
			out = append(out, d)
		}
	}
	return out
}
