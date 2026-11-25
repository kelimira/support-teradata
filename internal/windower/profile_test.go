package windower_test

import (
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
	emptyQueue(r, fresh, 3, 24, 3)
	p, err := rules.LoadProfile(path)
	if err != nil || p == nil || p.Windows != 1 {
		t.Fatalf("a corrupt profile did not start a new learning period: %+v %v", p, err)
	}
	if len(logged) == 0 || !strings.Contains(logged[0], "unreadable") {
		t.Errorf("the corrupt profile was not reported: %v", logged)
	}
}
