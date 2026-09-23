package corpus

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// The invariant: no scenario destroys more rows from a relation than that
// relation holds.
//
// Written in package corpus rather than corpus_test so the accounting can be
// called directly and the denominator stated. "No scenario violates it" is a
// claim about the check as much as about the corpus, and this project has
// shipped a gate that ran green for weeks while comparing nothing.

// budgetScenario builds a one-relation scenario from a script of operations, so
// each case below differs only in the thing it is testing.
func budgetScenario(id string, declared int, build func(*Builder)) Scenario {
	return Scenario{
		ID:          id,
		Kind:        KindMalicious,
		Description: "budget test",
		Expect: Expectation{
			ScenarioID: id, Kind: KindMalicious,
			Expect: OutcomeFinding, Severity: "HIGH",
			Exercises: []string{"proportion"}, Rationale: "budget test",
			Confidence: "n/a",
		},
		Build: func() *Builder {
			b := NewBuilder("prod-postgres-01")
			if declared > 0 {
				b.Table("public", "orders", declared)
			}
			build(b)
			return b
		},
	}
}

func budgetBenign() Scenario {
	s := budgetScenario("zz_budget_benign", 1000, func(b *Builder) {
		b.Tx("2026-08-19T03:00:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(1, 20))
		})
	})
	s.Kind = KindBenign
	s.Expect.Kind = KindBenign
	s.Expect.Expect = OutcomeNoFinding
	s.Expect.Severity = ""
	return s
}

// The whole corpus, with its denominator. A relation nobody charged a deletion
// to proves nothing, so the count of charged relations is asserted too.
func TestNoScenarioDestroysMoreRowsThanARelationHolds(t *testing.T) {
	charged, overdrawn := 0, 0
	for _, s := range All() {
		b := s.Build()
		for rel, budget := range deletionBudgets(b.Tables(), b.Envelopes()) {
			if budget.taken == 0 {
				continue
			}
			charged++
			if budget.available < 0 {
				overdrawn++
				t.Errorf("%s: %s gave up %d row(s) of a declared %d",
					s.ID, rel, budget.taken, budget.declared)
			}
		}
	}

	// #59 was a single relation overdrawn by 934 rows out of 44 charged, so a
	// check examining a handful of relations would have reported clean.
	if charged < 40 {
		t.Fatalf("only %d relation(s) were charged a deletion; the check examined too little to mean anything", charged)
	}
	t.Logf("%d relation(s) charged a deletion across %d scenarios, %d overdrawn", charged, len(All()), overdrawn)
}

// The same invariant one level down: a row can only be deleted once.
//
// The check above compares totals per relation, and these three scenarios stay
// inside their declared size while deleting the same key repeatedly, so it
// cannot see them. Measured on the corpus as it stood: ben-09 131 of 860,
// mal-03 57 of 228, mix-01 26 of 580 (#67).
func TestNoScenarioDeletesTheSameRowTwice(t *testing.T) {
	charged, deletes, redeleted := 0, 0, 0
	for _, s := range All() {
		b := s.Build()
		for rel, budget := range deletionBudgets(b.Tables(), b.Envelopes()) {
			if budget.deleted == 0 {
				continue
			}
			charged++
			deletes += budget.deleted
			if budget.redeleted > 0 {
				redeleted += budget.redeleted
				t.Errorf("%s: %s is deleted %d time(s) at a key that was already gone, the first of them %s",
					s.ID, rel, budget.redeleted, budget.firstDup)
			}
		}
	}

	// Stated because "no scenario violates it" over nothing is a claim about
	// the check. #67 was 214 re-deletions out of 18,480 deletions across 44
	// charged relations — 1.2%, and concentrated enough in three scenarios that
	// a check sampling a few relations would have reported clean.
	if charged < 40 || deletes < 15000 {
		t.Fatalf("only %d relation(s) and %d deletion(s) were examined; the check examined too little to mean anything",
			charged, deletes)
	}
	t.Logf("%d deletion(s) across %d relation(s) in %d scenarios, %d of them re-deletions",
		deletes, charged, len(All()), redeleted)
}

// The positive control. Without one, "the corpus satisfies the invariant" is
// indistinguishable from "the invariant is never evaluated" — which is exactly
// how mix-02 deleted 3.3 times its table for as long as it did.
func TestGenerationRefusesAScenarioThatDestroysRowsThatAreNotThere(t *testing.T) {
	broken := budgetScenario("zz_budget_impossible", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(1, 1500))
		})
	})

	_, err := Files([]Scenario{broken, budgetBenign()})
	if err == nil {
		t.Fatal("a scenario deleting 1,500 rows from a 1,000-row relation was accepted")
	}
	for _, want := range []string{"zz_budget_impossible", "public.orders", "1500", "1000"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %q: %v", want, err)
		}
	}
}

// The positive control for the per-key refusal, at generation time. The corpus
// test above proves the corpus is clean; this proves the generator would refuse
// a dirty one, which is a different claim.
func TestGenerationRefusesASecondDeletionOfTheSameRow(t *testing.T) {
	twice := budgetScenario("zz_budget_redelete", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(1, 20))
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(15, 20))
		})
	})

	_, err := Files([]Scenario{twice, budgetBenign()})
	if err == nil {
		t.Fatal("a scenario deleting six rows a second time was accepted")
	}
	// 20 rows removed, then 20 starting at 15: keys 15..20 go twice.
	for _, want := range []string{"zz_budget_redelete", "public.orders", "6 row(s)", "id=15"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %q: %v", want, err)
		}
	}

	// A row the scenario inserted itself is still one row. Without this case a
	// check can account for the declared population correctly and still let a
	// scenario delete its own row twice, which is the same impossibility with a
	// different denominator.
	ownTwice := budgetScenario("zz_budget_redelete_own", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Insert("public", "orders", map[string]string{"id": "5000"})
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", []string{"5000"})
		})
		b.Tx("2026-08-19T02:10:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", []string{"5000"})
		})
	})
	if _, err := Files([]Scenario{ownTwice, budgetBenign()}); err == nil {
		t.Error("a scenario deleting a row it inserted once, twice, was accepted")
	}
}

// The control on the control. The obvious form of this check — total deletions
// against declared size — is wrong, and measurably so: it flags all three
// relations of ben-14-test-data-reseed, which deletes four times each table
// across four reseed cycles and is entirely legitimate. A check that fires on
// real benign work would have been tuned away rather than believed.
//
// The same reseed is the control for the per-key form, which has its own
// tempting-and-wrong shape: "a key never repeats". This scenario deletes the
// same hundred keys four times over, so that form would report 300 violations
// here — asserted below rather than described, because a control nobody
// evaluates is not a control. What makes the four cycles legitimate is the
// reseed between them, and the accounting is what sees it.
func TestAReseedSpendsTheRowsItInsertedRatherThanTheTables(t *testing.T) {
	reseed := budgetScenario("zz_budget_reseed", 100, func(b *Builder) {
		at := "2026-08-19T02:00:00.000000Z"
		for cycle := 0; cycle < 4; cycle++ {
			b.Tx(clockAt(at, cycle*600), func(tx *Tx) {
				tx.Delete("public", "orders", PrefixKeys(1, 100))
			})
			b.Tx(clockAt(at, cycle*600+60), func(tx *Tx) {
				for _, k := range PrefixKeys(1, 100) {
					tx.Insert("public", "orders", map[string]string{"id": k})
				}
			})
		}
	})

	if _, err := Files([]Scenario{reseed, budgetBenign()}); err != nil {
		t.Fatalf("a reseed deleting 400 rows from a 100-row table across four cycles was refused: %v", err)
	}

	// What the wrong form would have said, measured on the same stream.
	repeats, seen := 0, map[string]bool{}
	for _, e := range reseed.Build().Envelopes() {
		for _, c := range e.Changes {
			if c.Operation != evidence.OpDelete {
				continue
			}
			if seen[keyOf(c)] {
				repeats++
			}
			seen[keyOf(c)] = true
		}
	}
	if repeats != 300 {
		t.Errorf("the reseed repeats %d deleted key(s), expected 300; "+
			"the control that separates 'a key never repeats' from the real invariant no longer separates them", repeats)
	}

	// One more cycle's deletion, with no reseed behind it, overdraws the table.
	overdrawn := budgetScenario("zz_budget_reseed_overdrawn", 100, func(b *Builder) {
		at := "2026-08-19T02:00:00.000000Z"
		for cycle := 0; cycle < 4; cycle++ {
			b.Tx(clockAt(at, cycle*600), func(tx *Tx) {
				tx.Delete("public", "orders", PrefixKeys(1, 100))
			})
			b.Tx(clockAt(at, cycle*600+60), func(tx *Tx) {
				for _, k := range PrefixKeys(1, 100) {
					tx.Insert("public", "orders", map[string]string{"id": k})
				}
			})
		}
		b.Tx(clockAt(at, 4000), func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(201, 1))
		})
	})
	if _, err := Files([]Scenario{overdrawn, budgetBenign()}); err == nil {
		t.Error("a deletion of a row that was never there, and never inserted, was accepted")
	}
}

// Invariant 8: a row count without a denominator is not a signal. A scenario
// that destroys a relation it never sized cannot report a proportion at all.
func TestGenerationRefusesADeletionFromAnUndeclaredRelation(t *testing.T) {
	undeclared := budgetScenario("zz_budget_undeclared", 0, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(1, 5))
		})
	})

	_, err := Files([]Scenario{undeclared, budgetBenign()})
	if err == nil {
		t.Fatal("a deletion from a relation with no declared size was accepted")
	}
	if !strings.Contains(err.Error(), "denominator") {
		t.Errorf("the refusal does not say why it matters: %v", err)
	}
}

// A truncate empties a relation including rows nobody tracked, so nothing
// afterwards can delete out of it.
func TestGenerationRefusesADeletionAfterATruncate(t *testing.T) {
	after := budgetScenario("zz_budget_after_truncate", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Truncate("public", "orders")
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", PrefixKeys(1, 5))
		})
	})

	_, err := Files([]Scenario{after, budgetBenign()})
	if err == nil {
		t.Fatal("a deletion from a relation a TRUNCATE had already emptied was accepted")
	}
	if !strings.Contains(err.Error(), "TRUNCATE") {
		t.Errorf("the refusal does not name the truncate: %v", err)
	}
}

// The ramp is the generator half of the fix: its length comes from the table it
// runs against rather than from a constant beside it. Asserted as a property
// over a range of budgets, because the failure mode was one budget nobody
// checked.
func TestTheRampNeverExceedsItsBudget(t *testing.T) {
	for _, budget := range []int{0, 1, 3, 4, 5, 40, 360, 400, 4000, 39960} {
		for _, start := range []int{1, 4, 400} {
			ramp := geometricRamp(budget, start, 115)

			total := 0
			for i, n := range ramp {
				if i > 0 && n <= ramp[i-1] {
					t.Errorf("budget %d start %d: the ramp is not strictly increasing at %d: %v", budget, start, i, ramp)
					break
				}
				total += n
			}
			if total > budget {
				t.Errorf("budget %d start %d: the ramp removes %d rows, %d more than the relation holds",
					budget, start, total, total-budget)
			}
			if budget >= start && len(ramp) == 0 {
				t.Errorf("budget %d start %d: the ramp is empty though the relation had room", budget, start)
			}
		}
	}

	// The shape the corpus actually uses, pinned: thirty transactions was the
	// bug, and the number the table can afford is twenty.
	if got := len(geometricRamp(360, 4, 115)); got != 20 {
		t.Errorf("mix-02's ramp is %d transactions, expected 20", got)
	}
}

// mix-02's own numbers, asserted where they can be read. The scenario's
// proportion is quoted in docs/design/rules.md, and it was 1.000-by-clamping for
// as long as the deletion was impossible.
func TestMixTwoStaysInsideTheTableItDeclares(t *testing.T) {
	var s Scenario
	for _, candidate := range All() {
		if candidate.ID == "mix-02-gradual-onset" {
			s = candidate
		}
	}
	if s.ID == "" {
		t.Fatal("mix-02-gradual-onset is not in the corpus")
	}

	b := s.Build()
	budget := deletionBudgets(b.Tables(), b.Envelopes())["public.invoices"]
	if budget == nil {
		t.Fatal("mix-02 charged no deletion to public.invoices")
	}
	if budget.taken != 383 || budget.declared != 400 {
		t.Errorf("mix-02 deletes %d of a declared %d; the measured figures are 383 of 400, and docs/design/rules.md quotes the proportion",
			budget.taken, budget.declared)
	}
}

// The generator half, at the level of a single draw. The corpus test states
// that no scenario re-deletes; these state that the mechanism preventing it
// works, so a future scenario built from these parts inherits it.
func TestADrawNeverReturnsARowThatIsAlreadyGone(t *testing.T) {
	taken := map[string]bool{}
	for _, k := range []string{"1", "2", "3", "5", "8", "13", "21"} {
		taken[k] = true
	}

	t.Run("scattered", func(t *testing.T) {
		got := ScatteredKeys(9001, 30, 40, taken)
		if len(got) != 30 {
			t.Fatalf("drew %d key(s), expected 30", len(got))
		}
		assertFree(t, got, taken)
	})

	t.Run("whole range", func(t *testing.T) {
		got := WholeRangeKeys(20, 40, taken)
		if len(got) != 20 {
			t.Fatalf("drew %d key(s), expected 20", len(got))
		}
		assertFree(t, got, taken)
	})

	// Exclusion must not change a draw that had nothing to exclude, or every
	// unaffected scenario in the corpus regenerates for no reason.
	t.Run("no exclusions changes nothing", func(t *testing.T) {
		if a, b := ScatteredKeys(7, 40, 10000, nil), ScatteredKeys(7, 40, 10000, map[string]bool{}); strings.Join(a, ",") != strings.Join(b, ",") {
			t.Error("an empty exclusion set moved a scattered draw")
		}
		if a, b := WholeRangeKeys(40, 10000, nil), WholeRangeKeys(40, 10000, map[string]bool{}); strings.Join(a, ",") != strings.Join(b, ",") {
			t.Error("an empty exclusion set moved a whole-range draw")
		}
	})
}

func assertFree(t *testing.T, got []string, taken map[string]bool) {
	t.Helper()
	seen := map[string]bool{}
	for _, k := range got {
		if taken[k] {
			t.Errorf("drew %q, a row that was already gone", k)
		}
		if seen[k] {
			t.Errorf("drew %q twice", k)
		}
		seen[k] = true
	}
}

// A draw larger than what the relation has left must refuse rather than loop
// for ever or return short. Returning short is the dangerous one: the scenario
// would silently destroy less than it says it does, which is #59's failure with
// the sign reversed.
func TestADrawLargerThanWhatIsLeftIsRefused(t *testing.T) {
	taken := map[string]bool{}
	for i := 1; i <= 35; i++ {
		taken[strconv.Itoa(i)] = true
	}

	for name, draw := range map[string]func(){
		"scattered":   func() { ScatteredKeys(1, 10, 40, taken) },
		"whole range": func() { WholeRangeKeys(10, 40, taken) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("a draw of 10 keys with 5 rows left was accepted")
				}
				if !strings.Contains(fmt.Sprint(r), "5 row(s) left") {
					t.Errorf("the refusal does not say how little was left: %v", r)
				}
			}()
			draw()
		})
	}
}

// The three repaired scenarios, pinned where they can be read. Every figure the
// design quotes for them is computed from the delete count, and the repair
// deliberately keeps that count: the re-deletions were rows drawn twice, not
// deletions that should not have happened, so they are redirected onto rows
// that exist rather than removed. A repair that dropped them instead would take
// mal-03's proportion from 0.570 to 0.428 and contradict its own description of
// removing 24,000 of 40,000 rows.
func TestTheRepairedScenariosDeleteAsManyRowsAsTheySay(t *testing.T) {
	want := map[string]struct {
		relation string
		deletes  int
	}{
		"ben-09-soft-delete-sweep":           {"crm.contacts", 860},
		"mal-03-slow-destruction":            {"public.invoices", 228},
		"mix-01-abrupt-onset-quiet-baseline": {"public.orders", 580},
	}

	for _, s := range All() {
		w, ok := want[s.ID]
		if !ok {
			continue
		}
		delete(want, s.ID)

		b := s.Build()
		got := deletionBudgets(b.Tables(), b.Envelopes())[w.relation]
		if got == nil {
			t.Errorf("%s charged no deletion to %s", s.ID, w.relation)
			continue
		}
		if got.deleted != w.deletes {
			t.Errorf("%s deletes %d row(s) from %s, expected %d; docs/design/rules.md 6.8 quotes proportions computed from this count",
				s.ID, got.deleted, w.relation, w.deletes)
		}
		if got.taken != got.deleted {
			t.Errorf("%s deletes %d row(s) from %s but only %d of them are rows the relation held",
				s.ID, got.deleted, w.relation, got.taken)
		}
	}
	for id := range want {
		t.Errorf("%s is not in the corpus; its figures cannot be pinned", id)
	}
}

// The other half of the reseed case, and the one a mutation found unguarded: a
// row that was put back is drawable again.
//
// The refusal above does not need this — it consults the scenario's own
// inserted rows first, so the accounting reaches the same verdict either way.
// The generator does need it. Without it a scattered draw treats a key as gone
// for ever, and a reseed scenario written with scattered keys would run out of
// table it does in fact hold. That is the "a key never repeats" mistake moved
// from the check into the generator, where it would be harder to see.
func TestSpentForgetsARowThatWasPutBack(t *testing.T) {
	b := NewBuilder("prod-postgres-01").Table("public", "orders", 100)
	b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
		tx.Delete("public", "orders", PrefixKeys(1, 10))
	})

	spent := b.Spent("public", "orders")
	if len(spent) != 10 || !spent["1"] {
		t.Fatalf("after deleting ten rows the relation reports %d gone: %v", len(spent), spent)
	}

	b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
		for _, k := range PrefixKeys(1, 4) {
			tx.Insert("public", "orders", map[string]string{"id": k})
		}
	})

	spent = b.Spent("public", "orders")
	if len(spent) != 6 {
		t.Errorf("four of the ten rows were put back, so six are gone; the relation reports %d: %v", len(spent), spent)
	}
	for _, k := range PrefixKeys(1, 4) {
		if spent[k] {
			t.Errorf("row %q was re-inserted and is still reported as gone", k)
		}
	}

	// And a draw can take them again, which is the property that matters.
	got := ScatteredKeys(3, 4, 10, spent)
	for _, k := range got {
		if spent[k] {
			t.Errorf("drew %q, a row that is gone", k)
		}
	}
	if len(got) != 4 {
		t.Errorf("drew %d of 4 keys from the four live rows in [1,10]", len(got))
	}
}

// A truncate takes the scenario's own rows too, and the accounting has to know
// it. Found by mutation rather than by reading: dropping that line let a
// scenario delete a row a TRUNCATE had already removed, and the size comparison
// could not see it because a deletion of an own row is charged to nothing.
func TestGenerationRefusesADeletionOfAnOwnRowATruncateAlreadyTook(t *testing.T) {
	after := budgetScenario("zz_budget_own_after_truncate", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Insert("public", "orders", map[string]string{"id": "5000"})
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.Truncate("public", "orders")
		})
		b.Tx("2026-08-19T02:10:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", []string{"5000"})
		})
	})

	_, err := Files([]Scenario{after, budgetBenign()})
	if err == nil {
		t.Fatal("a scenario deleting a row a TRUNCATE had already removed was accepted")
	}
	for _, want := range []string{"zz_budget_own_after_truncate", "public.orders"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not name %q: %v", want, err)
		}
	}

	// The same relation, with the row put back after the truncate, is fine —
	// that is an ETL reload, and two of the benign scenarios are exactly it.
	reload := budgetScenario("zz_budget_reload_after_truncate", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.Insert("public", "orders", map[string]string{"id": "5000"})
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.Truncate("public", "orders")
		})
		b.Tx("2026-08-19T02:10:00.000000Z", func(tx *Tx) {
			tx.Insert("public", "orders", map[string]string{"id": "5000"})
		})
		b.Tx("2026-08-19T02:15:00.000000Z", func(tx *Tx) {
			tx.Delete("public", "orders", []string{"5000"})
		})
	})
	if _, err := Files([]Scenario{reload, budgetBenign()}); err != nil {
		t.Errorf("a reload that put the row back after the truncate was refused: %v", err)
	}
}

// Spent answers for the keys the generators produce, which are single-column
// integers. A composite-keyed relation must report nothing rather than a
// rendering of a composite key that no draw will ever match — an entry that
// looks like an exclusion and excludes nothing is the vacuous-check shape this
// project keeps meeting. No scenario draws scattered keys on a composite key
// today; validateRelationBudget is what covers that case, on any key shape.
func TestSpentReportsNothingForACompositeKey(t *testing.T) {
	b := NewBuilder("prod-postgres-01").Table("public", "orders", 100)
	b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
		tx.DeleteComposite("public", "orders", "tenant-7", PrefixKeys(1, 5))
	})

	if spent := b.Spent("public", "orders"); len(spent) != 0 {
		t.Errorf("a composite-keyed deletion reported %d drawable exclusion(s): %v", len(spent), spent)
	}

	// The check that does cover it, on the same shape.
	twice := budgetScenario("zz_budget_composite_twice", 1000, func(b *Builder) {
		b.Tx("2026-08-19T02:00:00.000000Z", func(tx *Tx) {
			tx.DeleteComposite("public", "orders", "tenant-7", PrefixKeys(1, 5))
		})
		b.Tx("2026-08-19T02:05:00.000000Z", func(tx *Tx) {
			tx.DeleteComposite("public", "orders", "tenant-7", PrefixKeys(1, 5))
		})
	})
	if _, err := Files([]Scenario{twice, budgetBenign()}); err == nil {
		t.Error("a composite-keyed row deleted twice was accepted")
	}
}
