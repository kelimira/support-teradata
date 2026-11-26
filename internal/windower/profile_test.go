package windower_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

// emptyQueue closes one window that deletes n rows of a three-row table at
// the given hour after staleT0.
func emptyQueue(r *rig, w *windower.Windower, ordinal uint64, hour, n int) {
	r.t.Helper()
	r.accept(txn(ordinal, staleT0.Add(time.Duration(hour)*time.Hour), evidence.OpDelete, int(ordinal)*10, n))
	if err := w.Tick(ctx); err != nil {
		r.t.Fatal(err)
	}
}

func TestAnAgentLearnsThenJudgesWithWhatItLearned(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 3})
	r.baseline = map[string]int{"public.orders": 3}
	r.quiet = 2 * time.Minute
	path := filepath.Join(t.TempDir(), "ledger.profile")
	w := r.windower("src", "src-1")
	w.LearnFor, w.ProfilePath = 48*time.Hour, path
	if err := w.Tick(ctx); err != nil { // started before the traffic it learns
		t.Fatal(err)
	}

	// Learning: four windows inside the first 48 hours, each emptying the
	// table. Every one is judged exactly as with no profile.
	for i, hour := range []int{0, 12, 24, 36} {
		emptyQueue(r, w, uint64(i+1), hour, 3)
	}
	// Enforcing: the same emptying, then one far past its learned maximum.
	emptyQueue(r, w, 5, 48, 3)
	emptyQueue(r, w, 6, 50, 7)

	want := []rules.Verdict{rules.VerdictFinding, rules.VerdictFinding, rules.VerdictFinding, rules.VerdictFinding,
		rules.VerdictSuppressed, rules.VerdictFinding}
	if got := r.store.verdicts(rules.DetectorBulkDeletion); !reflect.DeepEqual(got, want) {
		t.Fatalf("verdicts = %v, want %v", got, want)
	}

	// A successor reads the profile the first process left, and does not
	// learn the windows it re-judges.
	p, err := rules.LoadProfile(path)
	if err != nil || p == nil || p.Windows != 4 {
		t.Fatalf("the profile on disk is %+v, %v; want 4 learned windows", p, err)
	}
	next := r.windower("src", "src-1")
	next.LearnFor, next.ProfilePath = 48*time.Hour, path
	emptyQueue(r, next, 7, 60, 3)
	if got := r.store.verdicts(rules.DetectorBulkDeletion); got[len(got)-1] != rules.VerdictSuppressed {
		t.Errorf("a restarted agent forgot what it learned: %v", got)
	}
}

// Seen on UAT, 2026-11-25: the database had been idle for five days, and its
// ledger still held a transaction from before the upgrade. The new agent judged
// it, so the learning period started five days in the past. The first new
// window was then past the period's end, and the profile froze with nothing
// learned. A new profile learns only what reaches the ledger after it.
func TestANewProfileDoesNotLearnWhatTheLedgerAlreadyHeld(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 3})
	r.baseline = map[string]int{"public.orders": 3}
	r.quiet = 2 * time.Minute
	r.accept(txn(1, staleT0, evidence.OpDelete, 10, 1))

	path := filepath.Join(t.TempDir(), "ledger.profile")
	w := r.windower("src", "src-1")
	w.LearnFor, w.ProfilePath = 24*time.Hour, path
	if err := w.Tick(ctx); err != nil { // the upgraded agent starts
		t.Fatal(err)
	}
	// The start is kept at once: a restart before anything is learned must
	// not move it past the transactions that arrived in between.
	if p, err := rules.LoadProfile(path); err != nil || p == nil || p.Through != 1 || p.Windows != 0 {
		t.Fatalf("the new profile was not kept with its start: %+v, %v", p, err)
	}
	for i, hour := range []int{120, 121, 122, 123} {
		emptyQueue(r, w, uint64(i+2), hour, 3)
	}

	p, err := rules.LoadProfile(path)
	if err != nil || p == nil {
		t.Fatalf("no profile on disk: %v", err)
	}
	if p.Frozen || p.Windows != 4 || !p.Since.Equal(staleT0.Add(120*time.Hour)) {
		t.Fatalf("the profile is %+v; want 4 windows learned from hour 120, still learning", p)
	}
}

func TestLearningOffJudgesEveryWindowAsBefore(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 3})
	r.baseline = map[string]int{"public.orders": 3}
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")
	w.ProfilePath = filepath.Join(t.TempDir(), "ledger.profile")
	for i := range 6 {
		emptyQueue(r, w, uint64(i+1), i*12, 3)
	}
	for _, v := range r.store.verdicts(rules.DetectorBulkDeletion) {
		if v != rules.VerdictFinding {
			t.Fatalf("with learning off a window was judged differently: %v", v)
		}
	}
}

// A restart DURING learning re-judges windows the profile already learned; they
// must not be counted twice. An unreadable profile starts learning again.
func TestARestartDuringLearningDoesNotRelearnAndACorruptProfileStartsOver(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 3})
	r.baseline = map[string]int{"public.orders": 3}
	r.quiet = 2 * time.Minute
	path := filepath.Join(t.TempDir(), "ledger.profile")
	w := r.windower("src", "src-1")
	w.LearnFor, w.ProfilePath = 48*time.Hour, path
	if err := w.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	emptyQueue(r, w, 1, 0, 3)
	emptyQueue(r, w, 2, 12, 3)

	// The successor is handed the same windows again, as after a lost reply.
	r.store.windows = r.store.windows[:0]
	next := r.windower("src", "src-1")
	next.LearnFor, next.ProfilePath = 48*time.Hour, path
	if err := next.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if p, _ := rules.LoadProfile(path); p == nil || p.Windows != 2 {
		t.Fatalf("re-judged windows were learned again: %+v", p)
	}

	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	var logged []string
	fresh := r.windower("src", "src-1")
	fresh.LearnFor, fresh.ProfilePath = 48*time.Hour, path
	fresh.Log = func(format string, args ...any) { logged = append(logged, format) }
	if err := fresh.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	emptyQueue(r, fresh, 3, 24, 3)
	p, err := rules.LoadProfile(path)
	if err != nil || p == nil || p.Windows != 1 {
		t.Fatalf("a corrupt profile did not start a new learning period: %+v %v", p, err)
	}
	if len(logged) == 0 || !strings.Contains(logged[0], "unreadable") {
		t.Errorf("the corrupt profile was not reported: %v", logged)
	}
}

// failingEnd fails the read of where the ledger ends while fail is set.
type failingEnd struct {
	windower.BoundedLedger
	fail *bool
}

func (f failingEnd) Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error) {
	if *f.fail {
		return evidence.Position{}, false, errors.New("ledger index unreadable")
	}
	return f.BoundedLedger.Accepted(ctx, sourceID, lineage)
}

// Without knowing where the ledger ends, a new profile cannot tell old evidence
// from new, so it waits: windows are judged as with no profile, and the next
// tick tries again.
func TestANewProfileWaitsUntilItCanReadWhereTheLedgerEnds(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 3})
	r.baseline = map[string]int{"public.orders": 3}
	r.quiet = 2 * time.Minute
	path := filepath.Join(t.TempDir(), "ledger.profile")
	fail := true
	var logged []string
	w := r.windower("src", "src-1")
	w.Ledger = failingEnd{BoundedLedger: w.Ledger, fail: &fail}
	w.LearnFor, w.ProfilePath = 48*time.Hour, path
	w.Log = func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }

	emptyQueue(r, w, 1, 0, 3)
	if p, _ := rules.LoadProfile(path); p != nil {
		t.Fatalf("a profile was kept without knowing where the ledger ends: %+v", p)
	}
	if len(logged) == 0 || !strings.Contains(logged[0], "ledger index unreadable") {
		t.Errorf("the wait was not reported: %v", logged)
	}

	fail = false
	emptyQueue(r, w, 2, 12, 3)
	emptyQueue(r, w, 3, 24, 3)
	if p, _ := rules.LoadProfile(path); p == nil || p.Windows != 1 || p.Through != 3 {
		t.Fatalf("learning did not start after the ledger could be read: %+v", p)
	}
}
