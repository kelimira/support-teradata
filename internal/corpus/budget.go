package corpus

import (
	"fmt"
	"sort"
	"strings"

	"github.com/kelimira/quell/internal/evidence"
)

// A relation cannot give up more rows than it holds.
//
// `mix-02-gradual-onset` deleted 1,334 rows from a relation it declared as
// holding 400 — 3.3 times the whole table. Nothing noticed, because
// `proportion` is deleted-over-declared-size and clamps at 1: the scenario
// reported a proportion of 1.000, which is what a total loss looks like, so the
// impossibility was invisible in every figure computed from it (#59).
//
// The accounting is deliberately key-aware rather than a comparison of two
// totals, because the total form is wrong. `ben-14-test-data-reseed` deletes
// four times each relation's declared size across four reseed cycles and is
// entirely legitimate: after the first cycle it is deleting rows it inserted
// itself. Measured across the corpus, the total form flags three relations in
// that one scenario and the key-aware form flags none, while both flag mix-02.
// Only a deletion the scenario cannot account for draws on the declared
// population.

// budget is one relation's row accounting as a scenario's stream is applied.
type budget struct {
	declared  int            // rows the scenario said the relation held
	available int            // how many of those are still there
	taken     int            // deletions charged to the declared population
	own       map[string]int // live rows the scenario inserted itself, by key
	emptied   bool           // a TRUNCATE removed everything, tracked or not
}

// deletionBudgets replays a scenario's stream against its declared table sizes.
//
// Returned keyed by relation, covering every relation that was declared or
// touched, so a caller can state its denominator. A check that examined nothing
// reports clean, and this project has been bitten by that shape before.
func deletionBudgets(declared map[string]int, envelopes []evidence.Envelope) map[string]*budget {
	budgets := map[string]*budget{}
	get := func(rel string) *budget {
		b, ok := budgets[rel]
		if !ok {
			size := declared[rel]
			b = &budget{declared: size, available: size, own: map[string]int{}}
			budgets[rel] = b
		}
		return b
	}
	for rel := range declared {
		get(rel)
	}

	for _, e := range envelopes {
		for _, c := range e.Changes {
			b := get(c.Schema + "." + c.Table)
			switch c.Operation {
			case evidence.OpInsert:
				b.own[keyOf(c)]++
			case evidence.OpDelete:
				// A row the scenario inserted is spent first: it is the one the
				// scenario can account for.
				k := keyOf(c)
				if b.own[k] > 0 {
					b.own[k]--
					continue
				}
				b.taken++
				b.available--
			case evidence.OpTruncate:
				// Everything goes, including rows nobody tracked.
				b.own = map[string]int{}
				b.available = 0
				b.emptied = true
			}
		}
	}
	return budgets
}

// validateRelationBudget refuses a scenario that destroys rows its own manifest
// says are not there.
//
// It runs at generation time rather than over the written fixtures on purpose:
// the acceptance criterion is that the generator enforces the invariant, not
// that the committed output happens to satisfy it. An impossible scenario now
// cannot be written to disk at all.
func validateRelationBudget(s Scenario, declared map[string]int, envelopes []evidence.Envelope) error {
	budgets := deletionBudgets(declared, envelopes)

	relations := make([]string, 0, len(budgets))
	for rel := range budgets {
		relations = append(relations, rel)
	}
	sort.Strings(relations)

	for _, rel := range relations {
		b := budgets[rel]
		if b.taken == 0 {
			continue
		}
		if _, ok := declared[rel]; !ok {
			// Invariant 8: a row count without a denominator is not a signal.
			return fmt.Errorf("scenario %q deletes %d row(s) from %s without declaring how many that relation held; "+
				"proportion is the primary feature and a row count with no denominator is not one", s.ID, b.taken, rel)
		}
		if b.available >= 0 {
			continue
		}
		if b.emptied {
			return fmt.Errorf("scenario %q deletes %d row(s) from %s after a TRUNCATE emptied it; "+
				"an emptied relation has no rows left to give up", s.ID, -b.available, rel)
		}
		return fmt.Errorf("scenario %q deletes %d row(s) it did not insert from %s, which it declares as holding %d; "+
			"a relation cannot give up more rows than it holds, and proportion clamps at 1 so the impossibility would not show in any figure",
			s.ID, b.taken, rel, b.declared)
	}
	return nil
}

// remainingRows reports how many of a relation's declared rows survive the
// transactions already built — the most a later segment may destroy.
//
// It is the fix for #59 in one line: a scenario assembled from a baseline and
// an attack must size the attack from what the baseline left, rather than
// declaring the two independently and hoping they agree. Counted from the
// baseline's own evidence rather than restated beside it, for the same reason
// OnsetOf is computed rather than declared — a number restated in two places
// drifts the first time either one changes.
func remainingRows(rows int, built []evidence.Envelope, schema, table string) int {
	rel := schema + "." + table
	b := deletionBudgets(map[string]int{rel: rows}, built)[rel]
	if b.available < 0 {
		return 0
	}
	return b.available
}

// geometricRamp returns the per-transaction row counts of destruction that
// starts at `start` rows and grows by `growth` percent each transaction, ending
// before it would remove more rows in total than `budget`.
//
// The budget is the parameter #59 was missing. A geometric ramp of fixed length
// has no relationship to the table it runs against: at fifteen percent over
// thirty transactions it removes 434 times its starting size, which was 3.3
// times the whole relation `mix-02-gradual-onset` declared. Length is therefore
// derived from the table rather than chosen beside it, and the same scenario
// stays coherent at any Scale.
//
// It stops rather than truncating the final transaction, because a clipped tail
// would break the strictly-increasing shape the acceleration features read.
func geometricRamp(budget, start, growth int) []int {
	if start < 1 || budget < start {
		return nil
	}
	var out []int
	next, spent := start, 0
	for spent+next <= budget {
		count := next
		spent += count
		out = append(out, count)

		next = next * growth / 100
		if next == count {
			next++ // keep the ramp strictly increasing at small values
		}
	}
	return out
}

// keyOf renders a change's replica identity as a comparable string, so a
// composite key compares as a whole rather than column by column.
func keyOf(c evidence.Change) string {
	names := make([]string, 0, len(c.Key))
	for n := range c.Key {
		names = append(names, n)
	}
	sort.Strings(names)

	var b strings.Builder
	for i, n := range names {
		if i > 0 {
			b.WriteByte('\x1f')
		}
		b.WriteString(n)
		b.WriteByte('=')
		if v := c.Key[n]; v != nil {
			b.WriteString(*v)
		} else {
			b.WriteString("\x00null")
		}
	}
	return b.String()
}
