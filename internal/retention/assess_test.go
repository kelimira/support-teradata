package retention

import (
	"strings"
	"testing"
)

// slot is CAPPED by default: the server has max_slot_wal_keep_size set, so its
// verdict is a real ceiling. The uncapped case is the dangerous one and gets its
// own tests below.
func slot(held uint64, status string) Observation {
	return Observation{Slot: "quell", Exists: true, Status: status, HeldBytes: held, ServerCapped: true}
}

func TestAssessLevels(t *testing.T) {
	const budget = 1 << 30 // 1 GiB

	for name, tc := range map[string]struct {
		o     Observation
		limit uint64
		want  Level
	}{
		"quiet slot within budget":      {slot(1<<20, "reserved"), budget, Healthy},
		"extended is not yet a problem": {slot(1<<20, "extended"), budget, Healthy},
		"exactly at the budget":         {slot(budget, "reserved"), budget, OverBudget},
		"one byte over":                 {slot(budget+1, "reserved"), budget, OverBudget},
		"one byte under":                {slot(budget-1, "reserved"), budget, Healthy},
		"no budget set, server content": {slot(1<<40, "reserved"), 0, Healthy},

		// The server outranks our budget: it is talking about data, we are
		// talking about disk.
		"unreserved beats a healthy byte count": {slot(1, "unreserved"), budget, AtRisk},
		"lost beats unreserved":                 {slot(1, "lost"), budget, Lost},
		"lost even with no budget":              {slot(0, "lost"), 0, Lost},

		// THE PRECEDENCE CASES ABOVE DID NOT TEST PRECEDENCE. All three hold a
		// single byte against a 1 GiB budget, so the budget branch never fires
		// and the ORDER of the two branches is never exercised -- moving the
		// budget check above the status switch changed no test result.
		//
		// These are the cases where both branches would fire and only one may
		// win. Getting it wrong downgrades a data-loss alarm to a disk signal,
		// which is exactly what the comment on that ordering says it prevents.
		"lost while also over budget":       {slot(2 << 30, "lost"), budget, Lost},
		"unreserved while also over budget": {slot(2 << 30, "unreserved"), budget, AtRisk},
	} {
		if got := Assess(tc.o, tc.limit).Level; got != tc.want {
			t.Errorf("%s: level = %v, want %v", name, got, tc.want)
		}
	}
}

// A slot that has vanished reads as zero bytes retained, which is exactly what a
// healthy idle slot reads. Absence has to be its own level or the safest-looking
// number in the system is also the most dangerous one.
func TestAMissingSlotIsNotHealthy(t *testing.T) {
	a := Assess(Observation{Slot: "quell", Exists: false}, 1<<30)
	if a.Level != Missing {
		t.Fatalf("level = %v, want Missing", a.Level)
	}
	if a.Level == Healthy {
		t.Fatal("a slot that does not exist was reported healthy")
	}
	if !strings.Contains(a.Because, "unobserved") {
		t.Errorf("the reason should say what is actually lost: %q", a.Because)
	}
}

// A missing slot must outrank everything, including a clean status string left
// over in the struct. Worst-wins is the property; this pins it.
func TestMissingOutranksAnyStatus(t *testing.T) {
	for _, status := range []string{"", "reserved", "extended", "unreserved", "lost"} {
		o := Observation{Slot: "quell", Exists: false, Status: status, HeldBytes: 0}
		if got := Assess(o, 1<<30).Level; got != Missing {
			t.Errorf("with a stale status %q, a non-existent slot assessed as %v", status, got)
		}
	}
}

// An unrecognised wal_status must not be silently treated as fine. PostgreSQL
// could add one; today's four are reserved, extended, unreserved and lost.
func TestAnUnknownStatusStillHonoursTheBudget(t *testing.T) {
	if got := Assess(slot(2<<30, "some_future_status"), 1<<30).Level; got != OverBudget {
		t.Errorf("level = %v, want OverBudget; an unfamiliar status must not suppress the "+
			"budget check", got)
	}
}

func TestTheReasonNamesTheNumbersItJudged(t *testing.T) {
	a := Assess(slot(3<<30, "reserved"), 1<<30)
	for _, want := range []string{"quell", "3072 MB", "1024 MB"} {
		if !strings.Contains(a.Because, want) {
			t.Errorf("the reason %q does not mention %q; a number without its reason gets "+
				"argued with", a.Because, want)
		}
	}
}

// Every expected value here was READ OUT OF pg_size_pretty on a live PostgreSQL,
// not written from belief. The version this replaces was a hand-made table
// asserting a 1024 threshold and one decimal place; the real function switches
// units at 10*1024 and prints integers, so two of its six rows were simply
// wrong and it agreed with pg_size_pretty on 4 of 28 values -- while being named
// TestHumanBytesMatchesPgSizePretty and never calling it.
//
// The live test compares against the real function directly, which is what makes
// this table a regression guard rather than a second opinion.
func TestHumanBytesMatchesPgSizePretty(t *testing.T) {
	for _, tc := range []struct {
		n    uint64
		want string
	}{
		{0, "0 bytes"},
		{1023, "1023 bytes"},
		{1024, "1024 bytes"},   // NOT "1.0 kB" -- the switch is at 10*1024
		{10239, "10239 bytes"}, // the boundary, from below
		{10240, "10 kB"},       // and from above
		{11264, "11 kB"},
		{1048576, "1024 kB"}, // NOT "1.0 MB"
		{42841520, "41 MB"},  // the figure quoted in the design doc
		{43002024, "41 MB"},
		{1073741824, "1024 MB"}, // NOT "1.0 GB"
		{3221225472, "3072 MB"},

		// The unit boundaries, which this table did not cover while the
		// function was wrong at every one of them. Each pair is the last value
		// of a range and the first value of the next. Taken from PostgreSQL
		// 15.19 rather than reasoned about -- reasoning about it is what
		// produced the two wrong rows this test is named after.
		{10485247, "10239 kB"},
		{10485248, "10 MB"},
		{10485759, "10 MB"},
		{10485760, "10 MB"},
		{10736893951, "10239 MB"},
		{10736893952, "10 GB"},
		{10737418239, "10 GB"},
		{10737418240, "10 GB"},
	} {
		if got := humanBytes(tc.n); got != tc.want {
			t.Errorf("humanBytes(%d) = %q, want %q (as pg_size_pretty renders it)",
				tc.n, got, tc.want)
		}
	}
}

func TestLevelStringsAreStable(t *testing.T) {
	// These end up in logs and alerts, so they are part of the contract.
	for lvl, want := range map[Level]string{
		Healthy: "healthy", Unguarded: "unguarded", OverBudget: "over_budget",
		AtRisk: "at_risk", Lost: "lost", Missing: "missing",
	} {
		if got := lvl.String(); got != want {
			t.Errorf("Level(%d).String() = %q, want %q", int(lvl), got, want)
		}
	}

	// An unnamed level must not render as a named one. Deleting the default arm
	// makes Level(99) print "healthy", which is the worst possible string for an
	// unrecognised state to take.
	if got := Level(99).String(); got == "healthy" || !strings.Contains(got, "99") {
		t.Errorf("Level(99).String() = %q; an unrecognised level must say so, not "+
			"impersonate a healthy one", got)
	}
}

// THE defect this package shipped with. No budget here AND no ceiling on the
// server means nothing in the system can ever raise an alarm for this slot --
// PostgreSQL only reports unreserved or lost when max_slot_wal_keep_size is set,
// and its default is -1. Measured: a real slot holding 1.5 GB graded healthy.
func TestNoBudgetAndNoServerCeilingCannotBeHealthy(t *testing.T) {
	uncapped := func(held uint64, status string) Observation {
		return Observation{Slot: "runaway", Exists: true, Status: status, HeldBytes: held}
	}

	for _, held := range []uint64{0, 1 << 20, 1_652_260_008, 1 << 50} {
		got := Assess(uncapped(held, "extended"), 0)
		if got.Level != Unguarded {
			t.Errorf("holding %d with no budget and no server ceiling assessed as %v, want "+
				"unguarded; a check that cannot fail is not a check", held, got.Level)
		}
		if !strings.Contains(got.Because, "max_slot_wal_keep_size") {
			t.Errorf("the reason must name the setting an operator has to change: %q", got.Because)
		}
	}

	// A budget restores the ceiling, so the same slot is judged normally.
	if got := Assess(uncapped(1<<20, "extended"), 1<<30).Level; got != Healthy {
		t.Errorf("with a budget set, an uncapped server assessed as %v, want healthy", got)
	}
	if got := Assess(uncapped(2<<30, "extended"), 1<<30).Level; got != OverBudget {
		t.Errorf("with a budget set and exceeded, assessed as %v, want over_budget", got)
	}
}

// Unguarded must never mask a real alarm. The server's verdict runs first.
func TestAServerAlarmOutranksUnguarded(t *testing.T) {
	for status, want := range map[string]Level{"lost": Lost, "unreserved": AtRisk} {
		o := Observation{Slot: "q", Exists: true, Status: status, HeldBytes: 1 << 20}
		if got := Assess(o, 0).Level; got != want {
			t.Errorf("wal_status=%s with no budget and no cap assessed as %v, want %v",
				status, got, want)
		}
	}
	// And a missing slot outranks everything, capped or not.
	if got := Assess(Observation{Slot: "q", Exists: false}, 0).Level; got != Missing {
		t.Errorf("a missing slot with no budget assessed as %v, want missing", got)
	}
}

// A NULL wal_status is reachable -- a physical slot created without reserving
// WAL reports NULL for wal_status, restart_lsn and the byte count at once,
// measured on PostgreSQL 15. It IS safe, but it must be recognised rather than
// arrived at by falling through, because "the server declined to state" and
// "the server says fine" must not share a code path.
func TestANullStatusIsRecognisedRatherThanAssumed(t *testing.T) {
	o := Observation{Slot: "phys", Exists: true, Status: "", HeldBytes: 0}
	a := Assess(o, 1<<30)
	if a.Level != Healthy {
		t.Errorf("a slot reserving no WAL assessed as %v, want healthy", a.Level)
	}
	if !strings.Contains(a.Because, "null") {
		t.Errorf("the reason must say the status was null rather than implying the server "+
			"called it fine: %q", a.Because)
	}
	// Including when there is no budget and no server cap: nothing is retained,
	// so there is nothing for an alarm to be about.
	if got := Assess(o, 0).Level; got != Healthy {
		t.Errorf("a slot reserving no WAL assessed as %v with no budget, want healthy", got)
	}
}

// A SERVER THAT CONTRADICTS ITSELF IS NOT AN ALL-CLEAR.
//
// A NULL wal_status means the slot reserves no write-ahead log. That is
// genuinely safe -- but only when the rest of the row agrees. A server that
// declines to state a status while the slot demonstrably holds a position is
// contradicting itself, and the guard for it (`o.RestartLSN == 0`) could be
// deleted without failing a single test: nothing drove a NULL status with a
// non-zero position.
func TestANullStatusIsOnlyHealthyWhenTheRestOfTheRowAgrees(t *testing.T) {
	for name, tc := range map[string]struct {
		o    Observation
		want Level
	}{
		"reserving nothing, and says so": {
			Observation{Slot: "q", Exists: true, Status: "", HeldBytes: 0, RestartLSN: 0, ServerCapped: true},
			Healthy,
		},
		"no status, but holding a position": {
			Observation{Slot: "q", Exists: true, Status: "", HeldBytes: 0, RestartLSN: 0x2B993E10, ServerCapped: true},
			AtRisk,
		},
		"no status, but holding bytes": {
			Observation{Slot: "q", Exists: true, Status: "", HeldBytes: 1 << 20, RestartLSN: 0, ServerCapped: true},
			AtRisk,
		},
	} {
		if got := Assess(tc.o, 1<<30).Level; got != tc.want {
			t.Errorf("%s: level = %v, want %v — an unreadable status is not an all-clear",
				name, got, tc.want)
		}
	}
}

// UNKNOWN IS NOT UNCAPPED.
//
// ServerCapped is a bool and the server has three answers: yes, no, and it
// would not say. Reading the third as "no" is the conservative direction for
// the GRADE and the wrong thing to SAY -- the connector prints
// "max_slot_wal_keep_size = -1" as a statement of fact, and would print it
// having been told nothing.
func TestAnUnknownServerCapIsGradedAsUncappedAndSaidDifferently(t *testing.T) {
	unknown := Observation{Slot: "q", Exists: true, Status: "reserved",
		HeldBytes: 1 << 20, ServerCapped: false, ServerCapUnknown: true}
	known := Observation{Slot: "q", Exists: true, Status: "reserved",
		HeldBytes: 1 << 20, ServerCapped: false}

	if got := Assess(unknown, 0).Level; got != Unguarded {
		t.Errorf("unknown cap graded %v, want Unguarded: assuming a ceiling that may not "+
			"exist is how a slot goes unwatched", got)
	}
	if got := Assess(known, 0).Level; got != Unguarded {
		t.Errorf("uncapped graded %v, want Unguarded", got)
	}

	a, b := Assess(unknown, 0).Because, Assess(known, 0).Because
	if a == b {
		t.Error("the two say the same thing; one of them is a claim about the server and " +
			"the other is a claim about our reading of it")
	}
	if !strings.Contains(a, "would not report") {
		t.Errorf("the unknown case does not say the server declined to answer: %q", a)
	}
	if !strings.Contains(b, "is unset on the server") {
		t.Errorf("the known case no longer states the fact it has: %q", b)
	}
}
