package corpus

import (
	"fmt"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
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

// A row can only be deleted once, and the count above cannot see it.
//
// The accounting was per-relation, so three scenarios stayed inside their
// declared size while deleting the same key repeatedly: `ben-09` 131 times,
// `mal-03` 57, `mix-01` 26 (#67). A stream describing 228 deletions of which 57
// remove a row that is already gone is not a stream PostgreSQL can emit, and
// every figure computed from it counts messages rather than rows.
//
// The rule is NOT "a key never repeats". `ben-14-test-data-reseed` deletes the
// rows it inserted, four cycles deep, and a reseed that reuses its key range is
// entirely legitimate. The rule is that a key must be LIVE when it is deleted:
// present in the declared population and not yet taken, or inserted since. That
// is what `gone` below tracks, and it is the same predicate the generator draws
// against, so the two cannot disagree.

// budget is one relation's row accounting as a scenario's stream is applied.
type budget struct {
	declared  int             // rows the scenario said the relation held
	available int             // how many of those are still there
	deleted   int             // DELETE messages the relation received, all of them
	taken     int             // deletions charged to the declared population
	own       map[string]int  // live rows the scenario inserted itself, by key
	gone      map[string]bool // keys whose row has been deleted and not put back
	redeleted int             // deletions of a row that was already gone
	firstDup  string          // the first such key, so a refusal can name one
	emptied   bool            // a TRUNCATE removed everything, tracked or not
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
			b = &budget{
				declared: size, available: size,
				own:  map[string]int{},
				gone: map[string]bool{},
			}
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
				// The row is there again, so it can be deleted again.
				k := keyOf(c)
				b.own[k]++
				delete(b.gone, k)
			case evidence.OpDelete:
				b.deleted++
				// A row the scenario inserted is spent first: it is the one the
				// scenario can account for.
				k := keyOf(c)
				if b.own[k] > 0 {
					b.own[k]--
					b.gone[k] = true
					continue
				}
				if b.gone[k] {
					// The row was already taken and nothing put it back. This
					// is charged to nothing, because there is nothing to charge
					// it to — it is a message describing a row that is not
					// there.
					b.redeleted++
					if b.firstDup == "" {
						b.firstDup = k
					}
					continue
				}
				b.gone[k] = true
				b.taken++
				b.available--
			case evidence.OpTruncate:
				// Everything goes, including rows nobody tracked. Untracked
				// rows are why a deletion after a truncate is refused outright
				// rather than judged key by key.
				for k := range b.own {
					b.gone[k] = true
				}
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

		// Checked before the size comparison and independently of it: these
		// scenarios stayed comfortably inside their declared size while
		// deleting rows that were no longer there, so the count-based refusal
		// below cannot see them (#67).
		if b.redeleted > 0 {
			return fmt.Errorf("scenario %q deletes %d row(s) from %s that were already gone, the first of them %s; "+
				"a row can only be deleted once, and a re-deletion inflates every figure computed from the delete count",
				s.ID, b.redeleted, rel, b.firstDup)
		}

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

// spentKeys reports the keys a relation no longer holds after the transactions
// already built — the rows a later draw must not take again.
//
// It is the generator's half of the invariant above, and it is deliberately the
// same replay rather than a second implementation of the same idea: a key the
// scenario re-inserted is live again and is absent here, so a reseed can spend
// its own rows as many times as it likes while a scattered draw still cannot
// take a row twice.
//
// Only single-column `id` keys are reported, because that is what the key
// generators produce. A composite key is not a candidate for one of these
// draws, and validateRelationBudget is what catches a violation on any key
// shape.
func spentKeys(declared map[string]int, envelopes []evidence.Envelope, schema, table string) map[string]bool {
	b, ok := deletionBudgets(declared, envelopes)[schema+"."+table]
	if !ok {
		return nil
	}
	out := make(map[string]bool, len(b.gone))
	for k := range b.gone {
		id, single := strings.CutPrefix(k, "id=")
		if single && !strings.Contains(id, "\x1f") {
			out[id] = true
		}
	}
	return out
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
