package windower_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

func deletionIn(t *testing.T, w protocol.JudgedWindow) rules.Finding {
	t.Helper()
	for _, f := range w.Findings {
		if f.Detector == rules.DetectorBulkDeletion {
			return f
		}
	}
	t.Fatal("no bulk-deletion finding")
	return rules.Finding{}
}

// A window with a finding lists every commit it judged, in commit order, with
// per-relation counts and whether each is the finding's evidence -- and
// nothing that could carry a key or a value.
func TestAWindowWithAFindingListsItsCommits(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")
	update := txn(0x102, staleT0.Add(2*time.Second), evidence.OpUpdate, 950, 2)
	for i := range update.Changes {
		update.Changes[i].New = update.Changes[i].Key
	}
	r.accept(
		txn(0x100, staleT0, evidence.OpInsert, 2001, 3),
		txn(0x101, staleT0.Add(time.Second), evidence.OpDelete, 1, 900),
		update,
	)
	r.tick(w)

	if len(r.store.windows) != 1 {
		t.Fatalf("%d windows, want 1", len(r.store.windows))
	}
	win := r.store.windows[0]
	if deletionIn(t, win).Verdict != rules.VerdictFinding {
		t.Fatalf("the 90%% delete is not a finding: %s", deletionIn(t, win).Explanation)
	}
	if win.CommitsTruncated {
		t.Error("three commits were reported as truncated")
	}
	if len(win.Commits) != 3 {
		t.Fatalf("%d commits, want 3", len(win.Commits))
	}
	// The update is the evidence of the overwrite finding the window also
	// raises (undecidable: no rewrite limit is set), so it is destructive too.
	// The insert is no finding's evidence.
	if f := win.Findings; len(f) != 2 || f[1].Detector != rules.DetectorBulkOverwrite || f[1].Verdict == rules.VerdictNoDestruction {
		t.Fatalf("findings %+v, want the deletion and a raised overwrite", f)
	}
	wantDestructive := []bool{false, true, true}
	wantCounts := []protocol.RelationCounts{
		{Relation: "public.orders", Inserted: 3},
		{Relation: "public.orders", Deleted: 900},
		{Relation: "public.orders", Updated: 2},
	}
	for i, c := range win.Commits {
		if i > 0 && c.Commit.Ordinal <= win.Commits[i-1].Commit.Ordinal {
			t.Errorf("commit %d is out of commit order", i)
		}
		if c.Destructive != wantDestructive[i] {
			t.Errorf("commit %s destructive = %t, want %t", c.TransactionRef, c.Destructive, wantDestructive[i])
		}
		if len(c.Relations) != 1 || c.Relations[0] != wantCounts[i] {
			t.Errorf("commit %s relations = %+v, want %+v", c.TransactionRef, c.Relations, wantCounts[i])
		}
		if c.TransactionRef == "" || c.Commit.Raw == "" || c.CommitTime.IsZero() {
			t.Errorf("commit %d is missing its identity: %+v", i, c)
		}
	}

	// The wire form: the contract's names, and no key or value anywhere in it.
	b, err := json.Marshal(win.Commits[1])
	if err != nil {
		t.Fatal(err)
	}
	want := `{"transaction_ref":"257","commit":{"raw":"0/101","ordinal":257},"commit_time":"2026-09-24T12:00:01Z","destructive":true,"relations":[{"relation":"public.orders","inserted":0,"updated":0,"deleted":900}]}`
	if string(b) != want {
		t.Errorf("commit serialises as\n%s\nwant\n%s", b, want)
	}
	if strings.Contains(string(b), "size_before") || strings.Contains(string(b), `"key"`) {
		t.Errorf("a commit carries what it must not: %s", b)
	}
}

// A window where nothing was raised sends no commits: the list exists for
// showing destruction, and a quiet window would otherwise send all of them.
func TestAQuietWindowSendsNoCommits(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")
	r.accept(txn(0x100, staleT0, evidence.OpInsert, 2001, 3), txn(0x101, staleT0.Add(time.Second), evidence.OpInsert, 3001, 2))
	r.tick(w)

	win := r.store.windows[0]
	if v := deletionIn(t, win).Verdict; v != rules.VerdictNoDestruction {
		t.Fatalf("verdict %s, want no_destruction", v)
	}
	if win.Commits != nil || win.CommitsTruncated {
		t.Errorf("a quiet window sent %d commits (truncated %t)", len(win.Commits), win.CommitsTruncated)
	}
	b, _ := json.Marshal(win)
	if strings.Contains(string(b), `"commits`) {
		t.Errorf("an old server would see a commits field on a quiet window: %s", b)
	}
}

// Over the cap, the commits kept are those nearest the destruction, and the
// list says it is partial.
func TestOverTheCapTheCommitsNearestTheDestructionAreKept(t *testing.T) {
	var envelopes []evidence.Envelope
	const n, deleteAt = 300, 150
	for i := range n {
		at := staleT0.Add(time.Duration(i) * time.Millisecond)
		if i == deleteAt {
			envelopes = append(envelopes, txn(uint64(0x1000+i), at, evidence.OpDelete, 1, 900))
			continue
		}
		envelopes = append(envelopes, txn(uint64(0x1000+i), at, evidence.OpInsert, 10_000+i, 1))
	}
	commits, truncated := windower.Commits(envelopes, []rules.Finding{{Detector: rules.DetectorBulkDeletion, Verdict: rules.VerdictFinding}}, nil)
	if !truncated {
		t.Error("300 commits capped at 200 are not marked truncated")
	}
	if len(commits) != protocol.MaxCommits {
		t.Fatalf("%d commits kept, want %d", len(commits), protocol.MaxCommits)
	}
	first, last := commits[0].Commit.Ordinal-0x1000, commits[len(commits)-1].Commit.Ordinal-0x1000
	if first != deleteAt-100 || last != deleteAt+99 {
		t.Errorf("kept commits %d..%d, want the 200 around the delete at %d (%d..%d)", first, last, deleteAt, deleteAt-100, deleteAt+99)
	}
	destructive := 0
	for i, c := range commits {
		if i > 0 && c.Commit.Ordinal <= commits[i-1].Commit.Ordinal {
			t.Fatal("the kept commits are not in commit order")
		}
		if c.Destructive {
			destructive++
		}
	}
	if destructive != 1 {
		t.Errorf("%d destructive commits kept, want the one delete", destructive)
	}
}

// forgetful is a ledger that no longer holds the transaction a window opened
// after: pruned, or lost with the task.
type forgetful struct{ windower.BoundedLedger }

func (forgetful) Get(context.Context, string) (evidence.Envelope, bool, error) {
	return evidence.Envelope{}, false, nil
}

// Destruction that opens a window is preceded by the previous window's last
// commit, read back from the ledger so the operator gets its transaction id
// and time, not only its position.
func TestDestructionOpeningAWindowReportsThePreviousWindowsLastCommit(t *testing.T) {
	for _, tc := range []struct {
		name   string
		forget bool
	}{{"the ledger holds it", false}, {"the ledger lost it", true}} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, map[string]int{"public.orders": 1000})
			r.quiet = 2 * time.Minute
			w := r.windower("src", "src-1")
			if tc.forget {
				w.Ledger = forgetful{w.Ledger}
			}

			r.accept(txn(0x100, staleT0, evidence.OpInsert, 2001, 3))
			r.tick(w)
			r.accept(txn(0x200, staleT0.Add(10*time.Minute), evidence.OpDelete, 1, 900))
			r.tick(w)

			if len(r.store.windows) != 2 {
				t.Fatalf("%d windows, want 2", len(r.store.windows))
			}
			first, second := r.store.windows[0], r.store.windows[1]
			if o := deletionIn(t, first).Observed; o != nil {
				t.Errorf("the insert window observed destruction: %+v", o)
			}
			o := deletionIn(t, second).Observed
			if o == nil || o.LastCommitBefore == nil {
				t.Fatalf("no last commit before on a delete that opened its window: %+v", o)
			}
			want := rules.Point{TransactionRef: "256", CommitPosition: "0/100", CommitTime: "2026-09-24T12:00:00.000000Z"}
			if tc.forget {
				want = rules.Point{CommitPosition: first.To.Raw}
			}
			if *o.LastCommitBefore != want {
				t.Errorf("last commit before = %+v, want %+v", *o.LastCommitBefore, want)
			}
			if n := o.TransactionsAfterLastCommitBefore; n == nil || *n != 1 {
				t.Errorf("transactions after = %v, want 1", n)
			}
			if second.From != first.To {
				t.Errorf("window 2 opens after %v, window 1 ended at %v", second.From, first.To)
			}
		})
	}
}

// The first window on a lineage has nothing before it, and says nothing.
func TestTheFirstWindowOnALineageHasNoCommitBefore(t *testing.T) {
	r := newRig(t, map[string]int{"public.orders": 1000})
	r.quiet = 2 * time.Minute
	w := r.windower("src", "src-1")
	r.accept(txn(0x100, staleT0, evidence.OpDelete, 1, 900))
	r.tick(w)

	o := deletionIn(t, r.store.windows[0]).Observed
	if o == nil {
		t.Fatal("no observed span")
	}
	if o.LastCommitBefore != nil || o.TransactionsAfterLastCommitBefore != nil {
		t.Errorf("a predecessor was invented for the lineage's first commit: %+v", o)
	}
}
