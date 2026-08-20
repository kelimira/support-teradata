package corpus

import (
	"strings"
	"testing"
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

// The control on the control. The obvious form of this check — total deletions
// against declared size — is wrong, and measurably so: it flags all three
// relations of ben-14-test-data-reseed, which deletes four times each table
// across four reseed cycles and is entirely legitimate. A check that fires on
// real benign work would have been tuned away rather than believed.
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
// proportion is quoted in docs/MVP-DESIGN.md, and it was 1.000-by-clamping for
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
		t.Errorf("mix-02 deletes %d of a declared %d; the measured figures are 383 of 400, and docs/MVP-DESIGN.md quotes the proportion",
			budget.taken, budget.declared)
	}
}
