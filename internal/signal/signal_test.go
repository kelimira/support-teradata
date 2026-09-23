package signal_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/signal"
)

func unsized(rows int) features.Set {
	return features.Set{
		Transactions: 4, Deletes: rows, DistinctSizes: 1, ModalSize: rows, ModalShare: 1,
		Relations:           []string{"public.orders"},
		DestroyedRelations:  []string{"public.orders"},
		UnrefilledRelations: []string{"public.orders"},
		Destroyed:           []features.RelationDestruction{{Relation: "public.orders", RowsDeleted: rows}},
	}
}

func sized(rows, size int) features.Set {
	s := unsized(rows)
	p := float64(rows) / float64(size)
	s.Destroyed[0].TableSize, s.Destroyed[0].SizeKnown, s.Destroyed[0].Proportion = size, true, p
	s.Proportion, s.ProportionKnown, s.ProportionCoverage = p, true, 1
	return s
}

func withLimit(n int) rules.Config {
	c := rules.DefaultConfig()
	c.Limits = map[string]int{"public.orders": n}
	return c
}

// Silence is not a signal. A window nobody needs to hear about must produce
// nothing, or the platform's scoring layer is fed noise it then has to decay away.
func TestSilenceProducesNoSignal(t *testing.T) {
	quiet := rules.Evaluate(features.Set{Transactions: 5, Inserts: 100}, rules.DefaultConfig())
	if quiet.Verdict != rules.VerdictNoDestruction {
		t.Fatalf("precondition: verdict is %q", quiet.Verdict)
	}
	if _, ok := signal.FromFinding(quiet); ok {
		t.Error("a window with no destruction emitted a signal")
	}
}

// "Destruction happened and we could not judge its scale" is not silence, and on
// a monitor the difference between those two is the whole product.
func TestUndecidableIsAnInfoSignalNotSilence(t *testing.T) {
	f := rules.Evaluate(unsized(900), rules.DefaultConfig())
	if f.Verdict != rules.VerdictUndecidable {
		t.Fatalf("precondition: verdict is %q", f.Verdict)
	}
	s, ok := signal.FromFinding(f)
	if !ok {
		t.Fatal("undecidable produced no signal; the platform never hears that we were unable to judge")
	}
	if s.Severity != "INFO" {
		t.Errorf("severity is %q, expected INFO", s.Severity)
	}
	if s.Confidence != 0 {
		t.Errorf("confidence is %v, expected 0: nothing was judged", s.Confidence)
	}
}

func TestFindingSeverityMapsToThePlatformLadder(t *testing.T) {
	s, ok := signal.FromFinding(rules.Evaluate(sized(900, 950), rules.DefaultConfig()))
	if !ok || s.Severity != "HIGH" {
		t.Errorf("a high finding maps to HIGH, got %q (emitted=%v)", s.Severity, ok)
	}
	if s.DetectorID != signal.DetectorID {
		t.Errorf("detector id is %q", s.DetectorID)
	}
}

// A declared limit needs no denominator, so nothing in that verdict is estimated.
func TestConfidenceIsOneWhenADeclaredLimitDecided(t *testing.T) {
	s, ok := signal.FromFinding(rules.Evaluate(unsized(900), withLimit(500)))
	if !ok {
		t.Fatal("a crossed limit produced no signal")
	}
	if s.Confidence != 1 {
		t.Errorf("confidence is %v, expected 1: the customer supplied the number", s.Confidence)
	}
}

// A proportion computed over half the relations must arrive saying so.
func TestConfidenceCarriesPartialCoverage(t *testing.T) {
	f := rules.Evaluate(sized(900, 950), rules.DefaultConfig())
	f.ProportionCoverage = 0.5
	s, _ := signal.FromFinding(f)
	if s.Confidence != 0.5 {
		t.Errorf("confidence is %v, expected the 0.5 coverage it rests on", s.Confidence)
	}
}

// The three states a check distinguishes are what a composite score destroys.
func TestEvidenceSurvivesWhole(t *testing.T) {
	f := rules.Evaluate(unsized(900), withLimit(500))
	s, _ := signal.FromFinding(f)
	if len(s.Evidence) != len(f.Checks) {
		t.Fatalf("evidence has %d checks, the finding had %d", len(s.Evidence), len(f.Checks))
	}
	var sawRaise, sawUnapplied bool
	for _, c := range s.Evidence {
		sawRaise = sawRaise || c.Raises
		sawUnapplied = sawUnapplied || !c.Applied
	}
	if !sawRaise {
		t.Error("the raised check did not survive; a breach would read as not-matched")
	}
	if !sawUnapplied {
		t.Error("a check that could not run did not survive; it is indistinguishable from one that passed")
	}
}

// Attribution never resolves here, so the key is always the relation form.
func TestCorrelationKeyIsSourceAndRelationSet(t *testing.T) {
	f := rules.Evaluate(unsized(900), withLimit(500)).WithIdentity("prod-pg")
	s, _ := signal.FromFinding(f)
	if s.CorrelationKey != "prod-pg/public.orders" {
		t.Errorf("correlation key is %q", s.CorrelationKey)
	}
}

// Same window, same signal -- no clock, no map iteration, no random id.
func TestSignalIsStableAcrossReplay(t *testing.T) {
	one, _ := signal.FromFinding(rules.Evaluate(unsized(900), withLimit(500)).WithIdentity("s"))
	two, _ := signal.FromFinding(rules.Evaluate(unsized(900), withLimit(500)).WithIdentity("s"))
	a, _ := json.Marshal(one)
	b, _ := json.Marshal(two)
	if string(a) != string(b) {
		t.Errorf("replay differs:\n a=%s\n b=%s", a, b)
	}
	if one.EventRef == "" || !strings.EqualFold(one.EventRef, two.EventRef) {
		t.Errorf("event ref is unstable or empty: %q vs %q", one.EventRef, two.EventRef)
	}
}

// The key must not depend on the order relations arrived in, or the platform
// scores two windows about the same tables as two different things.
//
// Every other test here uses a single relation, where ordering cannot show. A
// mutation reversing the sort survived until this existed -- and the first
// attempt at that mutation deleted the sort entirely, which merely stopped
// compiling and looked like a kill.
func TestCorrelationKeyDoesNotDependOnRelationOrder(t *testing.T) {
	key := func(rels ...string) string {
		s := features.Set{
			Transactions: 2, Deletes: 900,
			Relations: rels, DestroyedRelations: rels, UnrefilledRelations: rels,
		}
		for _, r := range rels {
			s.Destroyed = append(s.Destroyed, features.RelationDestruction{Relation: r, RowsDeleted: 450})
		}
		sig, ok := signal.FromFinding(rules.Evaluate(s, rules.DefaultConfig()).WithIdentity("prod-pg"))
		if !ok {
			t.Fatalf("no signal for %v", rels)
		}
		return sig.CorrelationKey
	}

	a := key("public.orders", "public.sessions")
	b := key("public.sessions", "public.orders")
	if a != b {
		t.Errorf("correlation key depends on arrival order:\n a=%q\n b=%q", a, b)
	}
	if !strings.Contains(a, "public.orders,public.sessions") {
		t.Errorf("key is not the sorted relation set: %q", a)
	}
}

// The rule that closed the window travels to the platform. A declared ceiling
// is rows per window; a signal that carries the number without the window
// hands the platform a quantity with no unit.
func TestTheWindowRuleReachesThePlatform(t *testing.T) {
	for _, closedBy := range []string{"end of input", "idle 2s"} {
		f := rules.Finding{Detector: rules.DetectorBulkDeletion, Verdict: rules.VerdictFinding,
			Severity: rules.SeverityHigh, WindowClosedBy: closedBy}
		s, ok := signal.FromFinding(f)
		if !ok {
			t.Fatalf("%q: a HIGH finding produced no signal", closedBy)
		}
		if s.WindowClosedBy != closedBy {
			t.Errorf("finding closed by %q reached the platform as %q", closedBy, s.WindowClosedBy)
		}
	}
}
