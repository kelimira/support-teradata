package windower_test

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/window"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

const corpusDir = "../../testdata/corpus"

var ctx = context.Background()

// memStore is the windower's Store, in memory.
type memStore struct {
	windows   []protocol.JudgedWindow
	snapshots []map[string]int
	resolved  map[string]string
	limits    rules.Config
}

func newStore() *memStore {
	return &memStore{resolved: map[string]string{}, limits: rules.DefaultConfig()}
}

func (s *memStore) LastWindowEnd(context.Context, string) (evidence.Position, bool, error) {
	if len(s.windows) == 0 {
		return evidence.Position{}, false, nil
	}
	return s.windows[len(s.windows)-1].To, true, nil
}

func (s *memStore) RulesConfig(context.Context) (rules.Config, error) { return s.limits, nil }

func (s *memStore) SaveSnapshot(_ context.Context, _ time.Time, sizes map[string]int) (string, error) {
	s.snapshots = append(s.snapshots, sizes)
	return string(rune('0' + len(s.snapshots))), nil
}

func (s *memStore) SaveWindow(_ context.Context, w protocol.JudgedWindow) error {
	for _, saved := range s.windows {
		if saved.To.Ordinal == w.To.Ordinal {
			return nil
		}
	}
	s.windows = append(s.windows, w)
	return nil
}

func detectionID(w protocol.JudgedWindow) string { return w.To.Raw + "/" + w.ClosedBy }

func (s *memStore) standing(since time.Time) []protocol.JudgedWindow {
	var out []protocol.JudgedWindow
	for _, w := range s.windows {
		if _, done := s.resolved[detectionID(w)]; done || !w.LastCommitAt.After(since) {
			continue
		}
		for _, f := range w.Findings {
			if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictFinding {
				out = append(out, w)
			}
		}
	}
	return out
}

func (s *memStore) FindingsUnderReview(_ context.Context, since time.Time) ([]protocol.UnderReview, error) {
	var out []protocol.UnderReview
	for _, w := range s.standing(since) {
		var before map[string]int
		if w.SnapshotBefore != "" {
			before = s.snapshots[int(w.SnapshotBefore[0]-'0')-1]
		}
		out = append(out, protocol.UnderReview{DetectionID: detectionID(w), Lineage: w.Lineage, From: w.From, To: w.To, SizesBefore: before})
	}
	return out, nil
}

func (s *memStore) ResolveExplained(_ context.Context, id, detail string) error {
	s.resolved[id] = detail
	return nil
}

func (s *memStore) verdicts(detector string) []rules.Verdict {
	var out []rules.Verdict
	for _, w := range s.windows {
		for _, f := range w.Findings {
			if f.Detector == detector {
				out = append(out, f.Verdict)
			}
		}
	}
	return out
}

// pruneLog records what was pruned without removing anything, so a test can
// both assert the boundary and keep replaying.
type pruneLog struct{ before []uint64 }

func (p *pruneLog) Prune(_ context.Context, _, _ string, before evidence.Position) (int64, error) {
	p.before = append(p.before, before.Ordinal)
	return 0, nil
}

// memoryBounded is the memory ledger, counting how many transactions any one
// decode handed out: the bound on what the windower ever holds decoded.
type memoryBounded struct {
	*ledger.Memory
	peak *int
}

func (m memoryBounded) Range(ctx context.Context, sourceID, lineage string, after, through evidence.Position) ([]evidence.Envelope, error) {
	out, err := m.Memory.Range(ctx, sourceID, lineage, after, through)
	if m.peak != nil && len(out) > *m.peak {
		*m.peak = len(out)
	}
	return out, err
}

type rig struct {
	t        *testing.T
	ledger   *ledger.Memory
	store    *memStore
	pruned   *pruneLog
	peak     int
	sizes    map[string]int
	accepted []uint64
	// baseline, when set, is a periodic sample that predates every window.
	baseline map[string]int
	// sizesAt and baselineAt are when each estimate in sizes and baseline
	// was made; absent means unknown.
	sizesAt, baselineAt map[string]time.Time
	quiet               time.Duration
	caught              bool
}

func newRig(t *testing.T, sizes map[string]int) *rig {
	t.Helper()
	return &rig{t: t, ledger: ledger.NewMemory(), store: newStore(), pruned: &pruneLog{}, sizes: sizes, caught: true}
}

func (r *rig) windower(sourceID, lineage string) *windower.Windower {
	return &windower.Windower{
		SourceID: sourceID, Lineage: lineage,
		Ledger: memoryBounded{Memory: r.ledger, peak: &r.peak}, Pruner: r.pruned, Store: r.store, Policy: window.DefaultPolicy(),
		Sizes: func(context.Context) (sizes.Estimate, error) {
			return sizes.Estimate{Rows: r.sizes, EstimatedAt: r.sizesAt}, nil
		},
		Baseline: func(time.Time) (sizes.Estimate, string, bool) {
			return sizes.Estimate{Rows: r.baseline, EstimatedAt: r.baselineAt}, "", r.baseline != nil
		},
		Quiet:    func() (time.Duration, bool) { return r.quiet, r.caught },
		Accepted: func(to evidence.Position) { r.accepted = append(r.accepted, to.Ordinal) },
	}
}

func (r *rig) accept(envelopes ...evidence.Envelope) {
	r.t.Helper()
	for _, e := range envelopes {
		if _, err := r.ledger.Accept(ctx, e); err != nil {
			r.t.Fatal(err)
		}
	}
}

func (r *rig) tick(w *windower.Windower) {
	r.t.Helper()
	if err := w.Tick(ctx); err != nil {
		r.t.Fatal(err)
	}
}

func scenario(t *testing.T, id string) ([]evidence.Envelope, map[string]int) {
	t.Helper()
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(corpusDir, id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	for _, sc := range manifest.Scenarios {
		if sc.ScenarioID == id {
			return evidence.SortedByCommit(envelopes), sc.Tables
		}
	}
	t.Fatalf("scenario %s is not in the manifest", id)
	return nil, nil
}

// A mass delete is one transaction. Nothing follows it, so the only thing
// that can close its window is the database going quiet.
func TestAMassDeleteIsReportedAsSoonAsTheDatabaseGoesQuiet(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)

	r.quiet = 30 * time.Second
	r.tick(w)
	if len(r.store.windows) != 0 {
		t.Fatal("thirty seconds of quiet is not idle")
	}

	r.quiet = 61 * time.Second
	r.tick(w)
	if len(r.store.windows) != 1 {
		t.Fatalf("got %d windows, want 1", len(r.store.windows))
	}
	if got := r.store.windows[0].ClosedBy; got != "idle 1m0s" {
		t.Errorf("closed by %q, want idle 1m0s", got)
	}
	if got := r.store.verdicts(rules.DetectorBulkDeletion); !reflect.DeepEqual(got, []rules.Verdict{rules.VerdictFinding}) {
		t.Errorf("verdicts = %v, want one finding", got)
	}
	if want := []uint64{r.store.windows[0].To.Ordinal}; !reflect.DeepEqual(r.accepted, want) {
		t.Errorf("accepted floor raised to %v, want %v", r.accepted, want)
	}
}

// A stream that is down, or replaying a backlog, has not gone quiet, however
// long ago its last transaction committed.
func TestNothingClosesForBeingIdleWhileTheStreamIsBehind(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)

	r.quiet, r.caught = time.Hour, false
	r.tick(w)
	if len(r.store.windows) != 0 {
		t.Fatal("a window closed while the stream was behind")
	}
	if len(r.accepted) != 0 {
		t.Fatal("the floor moved without a window")
	}
}

// The case review exists for, end to end: the truncate fires at once, the
// reload lands in a later window, and the finding is then marked explained.
func TestALateReloadFiresAndIsThenExplained(t *testing.T) {
	envelopes, sizes := scenario(t, "ben-12-etl-reload-later-transaction")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)

	firedBeforeExplained := false
	for _, e := range envelopes {
		r.accept(e)
		r.tick(w)
		if len(r.store.standing(time.Time{})) > 0 {
			firedBeforeExplained = true
		}
	}
	r.quiet = 2 * time.Minute
	r.tick(w)

	if !firedBeforeExplained {
		t.Error("the finding must be on the record before the reload arrives, not withheld for it")
	}
	fired := false
	for _, v := range r.store.verdicts(rules.DetectorBulkDeletion) {
		fired = fired || v == rules.VerdictFinding
	}
	if !fired {
		t.Error("the truncate never produced a finding")
	}
	if len(r.store.resolved) != 1 {
		t.Errorf("%d findings resolved, want 1", len(r.store.resolved))
	}
	if len(r.store.standing(time.Time{})) != 0 {
		t.Error("once the rows are back nothing is left standing")
	}
}

// Replaying a whole scenario in one burst, as after an outage, must yield the
// same windows as reading it live. Windows are cut on commit time.
func TestABacklogYieldsTheSameWindowsAsReadingLive(t *testing.T) {
	envelopes, sizes := scenario(t, "ben-06-purge-monotonic-key")

	live := newRig(t, sizes)
	lw := live.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	for _, e := range envelopes {
		live.accept(e)
		live.tick(lw)
	}

	burst := newRig(t, sizes)
	burst.caught = false
	bw := burst.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	burst.accept(envelopes...)
	burst.tick(bw)

	if len(live.store.windows) == 0 {
		t.Fatal("the live run produced no windows")
	}
	if len(burst.store.windows) != len(live.store.windows) {
		t.Fatalf("burst produced %d windows, live %d", len(burst.store.windows), len(live.store.windows))
	}
	for i := range live.store.windows {
		if live.store.windows[i].To != burst.store.windows[i].To {
			t.Errorf("window %d ends at %v live, %v burst", i, live.store.windows[i].To, burst.store.windows[i].To)
		}
		if live.store.windows[i].ClosedBy != burst.store.windows[i].ClosedBy {
			t.Errorf("window %d closed by %q live, %q burst", i, live.store.windows[i].ClosedBy, burst.store.windows[i].ClosedBy)
		}
	}
}

// A restarted process has no memory of the open window. It must rebuild it
// from the ledger and close it exactly as its predecessor would have.
func TestASuccessorResumesTheOpenWindow(t *testing.T) {
	envelopes, sizes := scenario(t, "ben-06-purge-monotonic-key")
	half := len(envelopes) / 2

	whole := newRig(t, sizes)
	ww := whole.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	whole.accept(envelopes...)
	whole.tick(ww)

	r := newRig(t, sizes)
	first := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes[:half]...)
	r.tick(first)

	successor := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes[half:]...)
	r.tick(successor)

	if len(r.store.windows) != len(whole.store.windows) {
		t.Fatalf("successor produced %d windows, one process %d", len(r.store.windows), len(whole.store.windows))
	}
	for i := range whole.store.windows {
		if whole.store.windows[i].To != r.store.windows[i].To {
			t.Errorf("window %d ends at %v, want %v", i, r.store.windows[i].To, whole.store.windows[i].To)
		}
		if whole.store.windows[i].Transactions != r.store.windows[i].Transactions {
			t.Errorf("window %d holds %d transactions, want %d", i, r.store.windows[i].Transactions, whole.store.windows[i].Transactions)
		}
	}
}

// Evidence a standing finding may still need is kept; everything else judged
// is pruned, up to but not including the newest transaction.
func TestPruningStopsAtWhatAStandingFindingStillNeeds(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)
	r.quiet = 2 * time.Minute
	r.tick(w)

	if len(r.pruned.before) != 1 {
		t.Fatalf("pruned %d times, want 1", len(r.pruned.before))
	}
	if r.pruned.before[0] != r.store.windows[0].From.Ordinal {
		t.Errorf("pruned before %d, want %d: the finding is under review, so its own window must survive the prune",
			r.pruned.before[0], r.store.windows[0].From.Ordinal)
	}
}

func TestAWindowIsJudgedWithoutSizesWhenTheyCannotBeSampled(t *testing.T) {
	envelopes, _ := scenario(t, "mal-01-mass-delete")
	r := newRig(t, nil)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)
	r.quiet = 2 * time.Minute
	r.tick(w)

	if got := r.store.verdicts(rules.DetectorBulkDeletion); !reflect.DeepEqual(got, []rules.Verdict{rules.VerdictUndecidable}) {
		t.Errorf("verdicts = %v: no denominator is undecidable, never clean", got)
	}
}

// The sizes a window is judged against must predate it. Sampled at the moment
// the window is read, a truncated table has no size left to measure against.
func TestAWindowIsMeasuredAgainstSizesThatPredateIt(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-04-truncate-several")
	r := newRig(t, map[string]int{}) // what the database says now: every size unknown
	r.baseline = sizes               // what it said before the window opened
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)
	r.quiet = 2 * time.Minute
	r.tick(w)

	if got := r.store.verdicts(rules.DetectorBulkDeletion); !reflect.DeepEqual(got, []rules.Verdict{rules.VerdictFinding}) {
		t.Errorf("verdicts = %v, want one finding", got)
	}
}

// The window carries what it saw of each relation, so a UI can show the
// numbers without the evidence. The mass delete empties one table.
func TestAWindowCarriesPerRelationCounts(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-01-mass-delete")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	r.accept(envelopes...)
	r.quiet = 2 * time.Minute
	r.tick(w)

	rels := r.store.windows[0].Relations
	if len(rels) == 0 {
		t.Fatal("the window names no relations")
	}
	deleted := 0
	for _, rel := range rels {
		deleted += rel.Deleted
		if rel.SizeBefore == nil {
			t.Errorf("%s has no size before, and the manifest sized it", rel.Relation)
		}
	}
	if deleted == 0 {
		t.Error("a mass delete counted no deletions")
	}
	if r.store.windows[0].Bytes == 0 {
		t.Error("the window says it judged no bytes")
	}
}

// A ledger holding a large backlog after a restart. On the first tick the
// windower must not decode it all at once: it must read up to the budget,
// close, and go round again. peak is the largest decoded set it ever held.
func TestAFirstTickAfterARestartNeverDecodesMoreThanTheBudget(t *testing.T) {
	r := newRig(t, map[string]int{"sales.order_items": 1_000_000})
	r.caught = false
	w := r.windower("db", "1")
	w.Policy.MaxBytes = 2 << 20 // 2 MiB
	w.Policy.MaxTransactions = 250_000

	wide := func(ordinal uint64) evidence.Envelope {
		e := evidence.Envelope{
			SchemaVersion: evidence.SchemaVersion, SourceID: "db", SourceType: evidence.SourcePostgreSQL, Lineage: "1",
			Begin: evidence.Position{Raw: "0/1", Ordinal: ordinal}, Commit: evidence.Position{Raw: "0/2", Ordinal: ordinal},
			CommitTime: evidence.NewTimestamp(time.Date(2026, 9, 22, 18, 53, 0, 0, time.UTC).Add(time.Duration(ordinal) * time.Second)),
		}
		id := "1"
		for i := 0; i < 5000; i++ {
			e.Changes = append(e.Changes, evidence.Change{Seq: i, Operation: evidence.OpInsert, Schema: "sales", Table: "order_items",
				Key: map[string]*string{"order_id": &id, "line": &id}, New: map[string]*string{"order_id": &id, "line": &id, "sku": &id}})
		}
		return e
	}
	var envelopes []evidence.Envelope
	for i := uint64(1); i <= 13; i++ {
		envelopes = append(envelopes, wide(i))
	}
	r.accept(envelopes...)
	one := window.Size(envelopes[0])
	t.Logf("each transaction is %d KB on the wire; 13 of them is %d KB against a %d KB budget", one/1024, 13*one/1024, w.Policy.MaxBytes/1024)

	r.tick(w)

	if len(r.store.windows) <= 1 {
		t.Error("a load over the budget must be split, not judged as one window")
	}
	perRead := w.Policy.MaxBytes/one + 1
	if r.peak > perRead {
		t.Errorf("one read decoded %d transactions at once; the budget allows %d plus the one that crossed it", r.peak, perRead-1)
	}
	if r.peak == 0 {
		t.Error("nothing was ever read")
	}
}

// CONTENT ANALYSIS REACHES THE FINDING. What the analyser says about a
// closing window goes into the rule stage for that window, and the finding the
// server receives carries it: the encrypted columns and the check that raised.
func TestWhatTheAnalyserSaysReachesTheFinding(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	r := newRig(t, sizes)
	w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
	var asked []evidence.Position
	w.Content = func(_ context.Context, closing []evidence.Envelope, through evidence.Position) []rules.EncryptedColumn {
		asked = append(asked, through)
		if len(closing) != len(envelopes) {
			t.Errorf("the analyser was shown %d transactions of a %d-transaction window", len(closing), len(envelopes))
		}
		return []rules.EncryptedColumn{{Relation: "public.accounts", Column: "iban", Rows: 360, Sampled: true}}
	}
	r.accept(envelopes...)
	r.quiet = 2 * time.Minute
	r.tick(w)

	if len(asked) != 1 || asked[0].Ordinal != envelopes[len(envelopes)-1].Commit.Ordinal {
		t.Fatalf("the analyser was asked through %v, want the window's last commit %d", asked, envelopes[len(envelopes)-1].Commit.Ordinal)
	}
	f := overwrite(t, r.store)
	if len(f.Encrypted) != 1 || f.Encrypted[0].Column != "iban" {
		t.Errorf("the finding carries %+v, want the analyser's verdict", f.Encrypted)
	}
	if !hasCheck(f, "content-analysis") {
		t.Errorf("the finding records no content-analysis check: %+v", f.Checks)
	}
}

// NO ANALYSER, NO CHANGE. The same window without one is judged exactly as it
// always was -- and an analyser that answers nothing, because it failed, is
// the same as none.
func TestNoAnalyserAndASilentOneJudgeAlike(t *testing.T) {
	envelopes, sizes := scenario(t, "mal-14-in-place-overwrite")
	judgeWith := func(content func(context.Context, []evidence.Envelope, evidence.Position) []rules.EncryptedColumn) rules.Finding {
		r := newRig(t, sizes)
		w := r.windower(envelopes[0].SourceID, envelopes[0].Lineage)
		w.Content = content
		r.accept(envelopes...)
		r.quiet = 2 * time.Minute
		r.tick(w)
		return overwrite(t, r.store)
	}
	none := judgeWith(nil)
	silent := judgeWith(func(context.Context, []evidence.Envelope, evidence.Position) []rules.EncryptedColumn { return nil })
	if none.FindingID != silent.FindingID || none.Verdict != silent.Verdict {
		t.Errorf("a silent analyser changed the finding: %s/%s against %s/%s", silent.FindingID, silent.Verdict, none.FindingID, none.Verdict)
	}
	if hasCheck(none, "content-analysis") || len(none.Encrypted) != 0 {
		t.Error("a window judged with no analyser records content analysis")
	}
}

func overwrite(t *testing.T, s *memStore) rules.Finding {
	t.Helper()
	for _, w := range s.windows {
		for _, f := range w.Findings {
			if f.Detector == rules.DetectorBulkOverwrite {
				return f
			}
		}
	}
	t.Fatal("no overwrite finding was saved")
	return rules.Finding{}
}

func hasCheck(f rules.Finding, name string) bool {
	for _, c := range f.Checks {
		if c.Name == name {
			return true
		}
	}
	return false
}
