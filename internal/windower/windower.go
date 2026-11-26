// Package windower turns the ledger into judged windows for one source.
//
// It holds nothing that cannot be rebuilt, except a small log of what judged
// windows removed from each relation (carried.go), which it keeps beside the
// ledger when told where. The open window is whatever the
// ledger holds past the last saved window, so a restart resumes exactly where
// the previous process stopped and judges the same runs. That is also why it
// reads the ledger and is not handed transactions as they arrive: a
// transaction is only ever judged after it is durable.
//
// While a window is open it holds only what the ledger's index says of each
// transaction: when it committed and what it weighs, which is all deciding
// where a window closes needs. The window is decoded when it closes, judged,
// and let go. A window open for fifteen minutes under steady traffic is
// otherwise fifteen minutes of every transaction held decoded, which measured
// 200 MB of a 512 MB agent at 200 transactions a second.
package windower

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/judge"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// BoundedLedger is a ledger that can describe its records without decoding
// them, and decode a range of them. *ledger.File satisfies it. The window is
// judged decoded, and decoding is what costs memory, so what is decoded is
// decided from Meta first; see ledger.File.Meta.
type BoundedLedger interface {
	ledger.Ledger
	Meta(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]ledger.Meta, error)
	Range(ctx context.Context, sourceID, lineage string, after, through evidence.Position) ([]evidence.Envelope, error)
}

// Pruner removes judged evidence strictly before a position. *ledger.File
// satisfies it.
type Pruner interface {
	Prune(ctx context.Context, sourceID, lineage string, before evidence.Position) (int64, error)
}

// Store is what the windower persists: the server side of the agent protocol,
// scoped to one agent. *agent.Client satisfies it.
//
// SaveWindow returns nil only once the server has ACCEPTED the window. That
// return is what the acknowledgement rule rests on, so an implementation that
// returns nil for anything less lets write-ahead log be released for evidence
// nobody holds a verdict on.
type Store interface {
	LastWindowEnd(ctx context.Context, lineage string) (evidence.Position, bool, error)
	RulesConfig(ctx context.Context) (rules.Config, error)
	SaveSnapshot(ctx context.Context, takenAt time.Time, sizes map[string]int) (string, error)
	SaveWindow(ctx context.Context, w protocol.JudgedWindow) error
	FindingsUnderReview(ctx context.Context, since time.Time) ([]protocol.UnderReview, error)
	ResolveExplained(ctx context.Context, detectionID, detail string) error
}

// Sizes samples table sizes from the database, with when each estimate was
// made. Nil Rows with a nil error means "could not sample right now": the
// window is still judged, without proportions, which the rules report as
// undecidable and never as clean.
type Sizes func(ctx context.Context) (sizes.Estimate, error)

// Baseline returns the newest stored size sample taken before a moment, with
// its id. ok is false when there is none.
//
// The sizes a window is measured against must predate it. By the time the
// windower first reads a window its transactions have committed, and a sample
// taken then describes the damage, not the table: after a TRUNCATE PostgreSQL
// reports the table's size as unknown, and the window that emptied it would be
// judged undecidable for want of the very number the truncate destroyed.
type Baseline func(before time.Time) (sample sizes.Estimate, id string, ok bool)

// Quiet reports how long the stream has been caught up with nothing to send:
// connected, hearing keepalives, and receiving no transactions. ok is false
// when that cannot be said, because the stream is down or still catching up,
// and then nothing may be closed for being idle.
type Quiet func() (d time.Duration, ok bool)

// Windower turns the ledger into judged windows for one source.
type Windower struct {
	SourceID string
	Lineage  string

	Ledger   BoundedLedger
	Pruner   Pruner
	Store    Store
	Policy   window.Policy
	Sizes    Sizes
	Baseline Baseline
	Quiet    Quiet

	// Accepted is told the end of every window the server accepted, in order.
	// It is the one place the acknowledgement floor is raised from. Nil is
	// allowed, for a caller that acknowledges nothing.
	Accepted func(to evidence.Position)

	// Now stamps size samples. Wall-clock, deliberately: a sample is taken at
	// a moment, not at a commit, and what a window needs to know is whether
	// the sample predates it. Nil means time.Now.
	Now func() time.Time

	// Log is told what the windower chose not to do and why. Nil is allowed.
	Log func(format string, args ...any)

	// Content, when set, is asked what the values a closing window rewrote
	// now are -- Elastio's encryption detector, in the agent -- and its
	// answer goes into the rule stage as rules.Config.Encrypted for that
	// window alone. It can only raise: whatever it returns, including nothing
	// because it failed, no finding is withheld. Through is the window's last
	// commit, so the values it holds for later windows stay where they are.
	// Nil means no content analysis, which is the default.
	Content    func(ctx context.Context, closing []evidence.Envelope, through evidence.Position) []rules.EncryptedColumn
	Corruption func() []rules.CorruptedColumn

	// HistoryPath, when set, is where the log of what judged windows removed
	// is kept across restarts; see carriedBefore. Empty keeps it in memory,
	// and a restart then starts it empty.
	HistoryPath string

	// LearnFor, when positive, turns on the learned profile: windows whose
	// last commit falls within LearnFor of the first one learned teach it,
	// and every later window is judged with it (rules.Profile). Zero turns it
	// off, and every window is judged as it was before profiles existed.
	// ProfilePath is where it is kept across restarts; empty keeps it in
	// memory, and a restart then starts a new learning period.
	LearnFor    time.Duration
	ProfilePath string

	profile          *rules.Profile
	profileAnnounced bool

	open      []ledger.Meta     // the open window, as the index describes it
	openBytes int               // canonical bytes of open, for the size budget
	openedAt  evidence.Position // exclusive start of the open window
	before    sizes.Estimate
	beforeID  string
	// history is what each judged window removed from each relation, and
	// when; see carriedBefore.
	history       []removal
	historyLoaded bool
	positioned    bool
	// tooBig names the findings review has already said it cannot afford,
	// so each is logged once rather than on every close for an hour.
	tooBig map[string]bool
}

// Tick reads what is newly durable and closes every window that is due.
func (w *Windower) Tick(ctx context.Context) error {
	if err := w.position(ctx); err != nil {
		return err
	}
	if err := w.read(ctx); err != nil {
		return err
	}
	if len(w.open) == 0 {
		return nil
	}

	// A window that went quiet, or ran too long, with nothing new behind it.
	quiet, ok := w.Quiet()
	if !ok {
		return nil
	}
	first := w.open[0].CommitTime
	last := w.open[len(w.open)-1].CommitTime
	if reason, closes := w.Policy.ClosesAt(first, last, last.Add(quiet)); closes {
		return w.close(ctx, len(w.open), reason)
	}
	return nil
}

func (w *Windower) position(ctx context.Context) error {
	if w.positioned {
		return nil
	}
	end, _, err := w.Store.LastWindowEnd(ctx, w.Lineage)
	if err != nil {
		return err
	}
	w.openedAt, w.positioned = end, true
	w.loadHistory()
	w.loadProfile(ctx) // before the first read, so it starts after what the ledger holds now
	return nil
}

// metaBatch is how many index entries one read describes. An entry is a few
// dozen bytes, so this bounds a read after a long outage, not a window.
const metaBatch = 10_000

// read pulls newly accepted transactions into the open window, closing the
// window each time the next transaction does not belong in it.
func (w *Windower) read(ctx context.Context) error {
	for {
		after := w.openedAt
		if n := len(w.open); n > 0 {
			after = evidence.Position{Ordinal: w.open[n-1].Ordinal}
		}
		batch, err := w.Ledger.Meta(ctx, w.SourceID, w.Lineage, after, metaBatch)
		if err != nil {
			return fmt.Errorf("read ledger: %w", err)
		}
		for _, m := range batch {
			if n := len(w.open); n > 0 {
				first := w.open[0].CommitTime
				last := w.open[n-1].CommitTime
				if reason, closes := w.Policy.Closes(first, last, m.CommitTime, n, w.openBytes); closes {
					if err = w.close(ctx, n, reason); err != nil {
						return err
					}
				}
			}
			if len(w.open) == 0 {
				w.before, w.beforeID = w.baseline(ctx, m.CommitTime)
			}
			w.open = append(w.open, m)
			w.openBytes += m.Size
		}
		if len(batch) < metaBatch {
			return nil
		}
	}
}

// baseline finds the sizes to measure a window against: the newest sample that
// predates it. With none on hand it samples now, which is right for a quiet
// table and better than nothing for the rest.
func (w *Windower) baseline(ctx context.Context, opens time.Time) (sizes.Estimate, string) {
	if w.Baseline != nil {
		if sizes, id, ok := w.Baseline(opens); ok {
			return sizes, id
		}
	}
	return w.sample(ctx)
}

// sample reads table sizes and stores them. A failure is not fatal to the
// window: it is judged without a denominator.
//
// The time is taken BEFORE the query runs. Taken after, a sample that raced
// a transaction could claim to predate it.
func (w *Windower) sample(ctx context.Context) (sizes.Estimate, string) {
	if w.Sizes == nil {
		return sizes.Estimate{}, ""
	}
	at := w.now()
	sample, err := w.Sizes(ctx)
	if err != nil || sample.Rows == nil {
		return sizes.Estimate{}, ""
	}
	id, err := w.Store.SaveSnapshot(ctx, at, sample.Rows)
	if err != nil {
		return sample, ""
	}
	return sample, id
}

func (w *Windower) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

// close judges the first n transactions of the open window and saves the
// result. Only once the server has accepted it does anything move: the open
// window shrinks, the acknowledgement floor rises, and review and pruning run.
//
// The window is decoded here and nowhere else, at most one byte budget of it
// plus a single transaction larger than the budget, and it is let go before
// review decodes anything.
func (w *Windower) close(ctx context.Context, n int, reason string) error {
	cfg, err := w.Store.RulesConfig(ctx)
	if err != nil {
		return err
	}
	closing, err := w.decode(ctx, w.open[:n])
	if err != nil {
		return err
	}
	after, afterID := w.sample(ctx)
	if w.Content != nil {
		cfg.Encrypted = w.Content(ctx, closing, closing[n-1].Commit)
	}

	bytes := 0
	for _, m := range w.open[:n] {
		bytes += m.Size
	}
	if w.Corruption != nil {
		cfg.Corrupted = w.Corruption()
	}
	// The profile in force is applied to review too, so a relation it explains
	// does not keep a refilled finding standing; window.Explained still
	// resolves only on a refill, never on the profile alone.
	judgedCfg := cfg
	judgedCfg.Profile = w.enforcedProfile(ctx, w.open[n-1].CommitTime)
	judged := judge.Window{
		SourceID: w.SourceID, Envelopes: closing,
		SizesBefore: w.before.Rows, SizesAfter: after.Rows,
		CarriedBefore: w.carriedBefore(w.before),
		ClosedBy:      reason, Config: judgedCfg,
		Start: startPoint(w.openedAt),
	}
	relations := Relations(closing, w.before.Rows)
	to, lastAt := closing[n-1].Commit, closing[n-1].CommitTime.Time()
	findings := judge.Findings(judged)
	w.completeStart(ctx, findings)
	commits, truncated := Commits(closing, findings, cfg.Corrupted)
	err = w.Store.SaveWindow(ctx, protocol.JudgedWindow{
		Lineage: w.Lineage,
		From:    w.openedAt, To: to,
		FirstCommitAt: closing[0].CommitTime.Time(), LastCommitAt: lastAt,
		Transactions: n, Bytes: bytes, ClosedBy: reason,
		SnapshotBefore: w.beforeID, SnapshotAfter: afterID,
		Relations: relations,
		Findings:  findings,
		Commits:   commits, CommitsTruncated: truncated,
	})
	if err != nil {
		return err
	}
	w.learn(ctx, findings, to, lastAt, cfg.ProportionThreshold)
	closing, judged = nil, judge.Window{}

	w.openedAt = to
	w.open = append([]ledger.Meta(nil), w.open[n:]...)
	w.openBytes -= bytes
	w.before, w.beforeID = sizes.Estimate{}, ""
	w.remember(relations, lastAt)
	if w.Accepted != nil {
		w.Accepted(to)
	}

	// Content verdicts belong to this window and must not contaminate review of older windows.
	cfg.Encrypted, cfg.Corrupted = nil, nil
	if err = w.review(ctx, judgedCfg, to, lastAt); err != nil {
		return err
	}
	return w.prune(ctx, to, lastAt)
}

// startPoint is the window's exclusive start as a rules.Point, or nil when
// nothing committed before it on this lineage. It carries the position alone;
// completeStart adds what the ledger still knows of that transaction.
func startPoint(at evidence.Position) *rules.Point {
	if at.Ordinal == 0 && at.Raw == "" {
		return nil
	}
	raw := at.Raw
	if raw == "" {
		raw = fmt.Sprintf("%X/%X", uint32(at.Ordinal>>32), uint32(at.Ordinal))
	}
	return &rules.Point{CommitPosition: raw}
}

// completeStart fills in the transaction id and commit time of the window's
// start, on every finding whose observed destruction began with the window's
// first transaction and so reports the start as its last commit before.
//
// It reads the ledger only when a finding needs it, because what it reads is
// the previous window's last transaction whole, and that can be the largest
// transaction the agent has held. When the ledger no longer has it -- pruned,
// or lost with the task -- the finding keeps the position alone, which is
// still where a restore would stop.
func (w *Windower) completeStart(ctx context.Context, findings []rules.Finding) {
	start := startPoint(w.openedAt)
	if start == nil {
		return
	}
	var needing []*rules.Observed
	for i := range findings {
		if o := findings[i].Observed; o.StartsAt(*start) {
			needing = append(needing, o)
		}
	}
	if len(needing) == 0 {
		return
	}
	id := evidence.Envelope{SourceID: w.SourceID, Lineage: w.Lineage, Commit: w.openedAt}.LogicalID()
	e, ok, err := w.Ledger.Get(ctx, id)
	if err != nil {
		w.logf("the commit before window %s could not be read from the ledger (%v); findings report its position alone", start.CommitPosition, err)
		return
	}
	if !ok {
		return
	}
	full := pointOf(e)
	for _, o := range needing {
		p := full
		o.LastCommitBefore = &p
	}
}

func pointOf(e evidence.Envelope) rules.Point {
	p := rules.Point{TransactionRef: e.TransactionRef, CommitPosition: e.Commit.Raw}
	if !e.CommitTime.IsZero() {
		p.CommitTime = e.CommitTime.String()
	}
	return p
}

// Commits lists a closing window's transactions for the server, in commit
// order, with what each did to each relation in counts, and whether it is in
// the evidence of a finding. Nil when every finding is no_destruction: the
// list exists to show the commits around destruction, and a quiet window
// sending its every commit would be most of the traffic for none of the use.
//
// At most protocol.MaxCommits are kept, those nearest a destructive one --
// the destructive transactions themselves first, then their neighbours
// outward -- and truncated says some were left out. Counted the way
// Relations counts the window, so a transaction held only as counts is
// listed like any other. No key and no value is read into it.
func Commits(closing []evidence.Envelope, findings []rules.Finding, corrupted []rules.CorruptedColumn) (commits []protocol.Commit, truncated bool) {
	raised := false
	for _, f := range findings {
		raised = raised || f.Verdict != rules.VerdictNoDestruction
	}
	if !raised || len(closing) == 0 {
		return nil, false
	}
	ordered := evidence.SortedByCommit(closing)
	destructive := rules.Destructive(ordered, findings, corrupted)

	keep := make([]int, len(ordered))
	for i := range keep {
		keep[i] = i
	}
	if len(ordered) > protocol.MaxCommits {
		dist := distanceToDestructive(ordered, destructive)
		sort.SliceStable(keep, func(a, b int) bool { return dist[keep[a]] < dist[keep[b]] })
		keep = keep[:protocol.MaxCommits]
		sort.Ints(keep)
		truncated = true
	}
	commits = make([]protocol.Commit, 0, len(keep))
	for _, i := range keep {
		e := ordered[i]
		commits = append(commits, protocol.Commit{
			TransactionRef: e.TransactionRef,
			Commit:         e.Commit,
			CommitTime:     e.CommitTime.Time(),
			Destructive:    destructive[e.Commit.Ordinal],
			Relations:      Relations([]evidence.Envelope{e}, nil),
		})
	}
	return commits, truncated
}

// distanceToDestructive is, for each transaction, how many commits separate
// it from the nearest destructive one. With none destructive every distance
// is equal, and the earliest commits are the ones kept.
func distanceToDestructive(ordered []evidence.Envelope, destructive map[uint64]bool) []int {
	const far = int(^uint(0) >> 1)
	dist := make([]int, len(ordered))
	last := -1
	for i, e := range ordered {
		if destructive[e.Commit.Ordinal] {
			last = i
		}
		dist[i] = far
		if last >= 0 {
			dist[i] = i - last
		}
	}
	last = -1
	for i := len(ordered) - 1; i >= 0; i-- {
		if destructive[ordered[i].Commit.Ordinal] {
			last = i
		}
		if last >= 0 && last-i < dist[i] {
			dist[i] = last - i
		}
	}
	return dist
}

// decode reads the transactions the open window describes. The ledger is
// asked for its range and the result is matched to the window entry by entry,
// so a record that arrived below the window's end after it was described,
// which the window never contained, is not judged with it.
func (w *Windower) decode(ctx context.Context, window []ledger.Meta) ([]evidence.Envelope, error) {
	got, err := w.Ledger.Range(ctx, w.SourceID, w.Lineage, w.openedAt, evidence.Position{Ordinal: window[len(window)-1].Ordinal})
	if err != nil {
		return nil, fmt.Errorf("read ledger: %w", err)
	}
	out := got[:0]
	i := 0
	for _, e := range got {
		if i < len(window) && e.Commit.Ordinal == window[i].Ordinal {
			out = append(out, e)
			i++
		}
	}
	clear(got[len(out):])
	if len(out) != len(window) {
		return nil, fmt.Errorf("read ledger: the window holds %d transactions and the ledger returned %d of them", len(window), len(out))
	}
	return out, nil
}

// Relations counts what a window saw of each relation, in name order so the
// same window always serialises the same way.
func Relations(envelopes []evidence.Envelope, before map[string]int) []protocol.RelationCounts {
	byName := map[string]*protocol.RelationCounts{}
	counts := func(rel string) *protocol.RelationCounts {
		r := byName[rel]
		if r == nil {
			r = &protocol.RelationCounts{Relation: rel}
			if n, ok := before[rel]; ok {
				size := n
				r.SizeBefore = &size
			}
			byName[rel] = r
		}
		return r
	}
	for _, e := range envelopes {
		if co := e.CountsOnly; co != nil {
			for _, c := range co.Relations {
				r := counts(c.Relation())
				r.Inserted += c.Inserted
				r.Updated += c.Updated
				r.Deleted += c.Deleted
				r.Truncated = r.Truncated || c.Truncated > 0
			}
		}
		for _, c := range e.Changes {
			r := counts(c.Schema + "." + c.Table)
			switch c.Operation {
			case evidence.OpInsert:
				r.Inserted++
			case evidence.OpUpdate:
				r.Updated++
			case evidence.OpDelete:
				r.Deleted++
			case evidence.OpTruncate:
				r.Truncated = true
			}
		}
	}
	names := make([]string, 0, len(byName))
	for rel := range byName {
		names = append(names, rel)
	}
	sort.Strings(names)
	out := make([]protocol.RelationCounts, 0, len(names))
	for _, rel := range names {
		out = append(out, *byName[rel])
	}
	return out
}

// review asks, of every standing finding still inside its review period,
// whether what has happened since accounts for it.
//
// What review reads is bounded by the same byte budget as a window, and the
// judged window is let go before it reads. Review re-reads a finding's whole
// window and everything since, decoded, and on a large deletion that is the
// largest thing the agent ever holds: measured on a one-million-row DELETE
// followed by a 500,000-row reload, review alone decoded 750 MB, beside the
// window it had just judged. A finding whose evidence is over the budget is
// left standing and said so once. Leaving it standing is the direction this
// is allowed to be wrong in: review only ever removes findings, and a human
// can still resolve one.
func (w *Windower) review(ctx context.Context, cfg rules.Config, now evidence.Position, nowAt time.Time) error {
	standing, err := w.standing(ctx, nowAt)
	if err != nil {
		return err
	}
	for _, f := range standing {
		if f.To.Ordinal >= now.Ordinal {
			continue
		}
		run, ok, readErr := w.readForReview(ctx, f, now)
		if readErr != nil {
			return fmt.Errorf("read ledger for review: %w", readErr)
		}
		if !ok {
			continue
		}
		original, later, whole := splitForReview(run, f, now)
		run = nil
		if !whole {
			// The ledger no longer holds the finding's own evidence: the task
			// was replaced and its ledger lost, or it was pruned. Judging only
			// what followed would "explain" the finding with unrelated
			// activity -- measured on UAT: a later delete-and-refill of the
			// same table resolved an earlier deletion it had nothing to do
			// with. Leave it standing; a human can still resolve it.
			continue
		}
		explanation, ok := window.Explained(judge.Window{
			SourceID: w.SourceID, Envelopes: original, SizesBefore: f.SizesBefore, Config: cfg,
		}, later)
		if !ok {
			continue
		}
		if err = w.Store.ResolveExplained(ctx, f.DetectionID, explanation.Explanation); err != nil {
			return err
		}
	}
	return nil
}

// readForReview reads a finding's window and what followed it, up to now. ok
// is false when that is more than the budget allows; see review.
func (w *Windower) readForReview(ctx context.Context, f protocol.UnderReview, now evidence.Position) ([]evidence.Envelope, bool, error) {
	if w.Policy.MaxBytes > 0 {
		metas, err := w.Ledger.Meta(ctx, w.SourceID, w.Lineage, f.From, 0)
		if err != nil {
			return nil, false, err
		}
		need := 0
		for _, m := range metas {
			if m.Ordinal > now.Ordinal {
				break
			}
			need += m.Size
		}
		if need > w.Policy.MaxBytes {
			if !w.tooBig[f.DetectionID] {
				if w.tooBig == nil || len(w.tooBig) > 1000 {
					w.tooBig = map[string]bool{}
				}
				w.tooBig[f.DetectionID] = true
				w.logf("finding %s is left standing without review: its evidence and what followed are %d bytes, over the %d the agent may decode at once; it can still be resolved by hand",
					f.DetectionID, need, w.Policy.MaxBytes)
			}
			return nil, false, nil
		}
	}
	run, err := w.Ledger.Range(ctx, w.SourceID, w.Lineage, f.From, now)
	return run, err == nil, err
}

func (w *Windower) logf(format string, args ...any) {
	if w.Log != nil {
		w.Log(format, args...)
	}
}

// splitForReview divides what the ledger holds after a finding's start into
// the finding's own window and what followed it, up to now. whole is false
// when the ledger holds none of the finding's own window, which review must
// never mistake for a window with nothing in it.
func splitForReview(run []evidence.Envelope, f protocol.UnderReview, now evidence.Position) (original, later []evidence.Envelope, whole bool) {
	for _, e := range run {
		switch {
		case e.Commit.Ordinal <= f.To.Ordinal:
			original = append(original, e)
		case e.Commit.Ordinal <= now.Ordinal:
			later = append(later, e)
		}
	}
	if len(original) == 0 || original[len(original)-1].Commit.Ordinal != f.To.Ordinal {
		return nil, nil, false
	}
	return original, later, true
}

// standing is the findings under review on this lineage, in the order the
// server lists them.
func (w *Windower) standing(ctx context.Context, now time.Time) ([]protocol.UnderReview, error) {
	since := now.Add(-w.Policy.Review)
	all, err := w.Store.FindingsUnderReview(ctx, since)
	if err != nil {
		return nil, err
	}
	var out []protocol.UnderReview
	for _, f := range all {
		if f.Lineage == w.Lineage {
			out = append(out, f)
		}
	}
	return out, nil
}

// prune drops evidence nothing will read again: everything judged, except
// what a standing finding under review still needs in order to be explained.
// The floor is derived from the review list rather than asked for: the
// protocol has no separate call, and the list is already in hand.
func (w *Windower) prune(ctx context.Context, now evidence.Position, nowAt time.Time) error {
	if w.Pruner == nil {
		return nil
	}
	before := now
	standing, err := w.standing(ctx, nowAt)
	if err != nil {
		return err
	}
	for _, f := range standing {
		if f.From.Ordinal < before.Ordinal {
			before = f.From
		}
	}
	if _, err = w.Pruner.Prune(ctx, w.SourceID, w.Lineage, before); err != nil {
		return err
	}
	return nil
}
