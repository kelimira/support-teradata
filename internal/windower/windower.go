// Package windower turns the ledger into judged windows for one source.
//
// It holds nothing that cannot be rebuilt. The open window is whatever the
// ledger holds past the last saved window, so a restart resumes exactly where
// the previous process stopped and judges the same runs. That is also why it
// reads the ledger and is not handed transactions as they arrive: a
// transaction is only ever judged after it is durable.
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
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// BoundedLedger is a ledger that can be read by size. *ledger.File satisfies
// it. The window is held decoded, and decoding is what costs memory, so what
// is read must be bounded before it is decoded; see ledger.File.SinceBytes.
type BoundedLedger interface {
	ledger.Ledger
	SinceBytes(ctx context.Context, sourceID, lineage string, after evidence.Position, budget int) ([]evidence.Envelope, error)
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

// Sizes samples table sizes from the database. A nil map with a nil error
// means "could not sample right now": the window is still judged, without
// proportions, which the rules report as undecidable and never as clean.
type Sizes func(ctx context.Context) (map[string]int, error)

// Baseline returns the newest stored size sample taken before a moment, with
// its id. ok is false when there is none.
//
// The sizes a window is measured against must predate it. By the time the
// windower first reads a window its transactions have committed, and a sample
// taken then describes the damage, not the table: after a TRUNCATE PostgreSQL
// reports the table's size as unknown, and the window that emptied it would be
// judged undecidable for want of the very number the truncate destroyed.
type Baseline func(before time.Time) (sizes map[string]int, id string, ok bool)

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

	open       []evidence.Envelope
	openBytes  int               // canonical bytes of open, for the size budget
	openedAt   evidence.Position // exclusive start of the open window
	before     map[string]int
	beforeID   string
	positioned bool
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
	first := w.open[0].CommitTime.Time()
	last := w.open[len(w.open)-1].CommitTime.Time()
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
	return nil
}

// read pulls newly accepted transactions into the open window, closing the
// window each time the next transaction does not belong in it.
func (w *Windower) read(ctx context.Context) error {
	for {
		after := w.openedAt
		if n := len(w.open); n > 0 {
			after = w.open[n-1].Commit
		}
		// Read at most a budget's worth past what is already open, so the
		// decoded set never exceeds one budget plus one transaction.
		room := w.Policy.MaxBytes - w.openBytes
		if room < 1 {
			room = 1
		}
		batch, err := w.Ledger.SinceBytes(ctx, w.SourceID, w.Lineage, after, room)
		if err != nil {
			return fmt.Errorf("read ledger: %w", err)
		}
		for _, e := range batch {
			if n := len(w.open); n > 0 {
				first := w.open[0].CommitTime.Time()
				last := w.open[n-1].CommitTime.Time()
				if reason, closes := w.Policy.Closes(first, last, e.CommitTime.Time(), n, w.openBytes); closes {
					if err = w.close(ctx, n, reason); err != nil {
						return err
					}
				}
			}
			if len(w.open) == 0 {
				w.before, w.beforeID = w.baseline(ctx, e.CommitTime.Time())
			}
			w.open = append(w.open, e)
			w.openBytes += window.Size(e)
		}
		if len(batch) == 0 {
			return nil
		}
	}
}

// baseline finds the sizes to measure a window against: the newest sample that
// predates it. With none on hand it samples now, which is right for a quiet
// table and better than nothing for the rest.
func (w *Windower) baseline(ctx context.Context, opens time.Time) (map[string]int, string) {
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
func (w *Windower) sample(ctx context.Context) (map[string]int, string) {
	if w.Sizes == nil {
		return nil, ""
	}
	at := w.now()
	sizes, err := w.Sizes(ctx)
	if err != nil || sizes == nil {
		return nil, ""
	}
	id, err := w.Store.SaveSnapshot(ctx, at, sizes)
	if err != nil {
		return sizes, ""
	}
	return sizes, id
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
func (w *Windower) close(ctx context.Context, n int, reason string) error {
	closing := w.open[:n]
	cfg, err := w.Store.RulesConfig(ctx)
	if err != nil {
		return err
	}
	after, afterID := w.sample(ctx)

	judged := judge.Window{
		SourceID: w.SourceID, Envelopes: closing,
		SizesBefore: w.before, SizesAfter: after,
		ClosedBy: reason, Config: cfg,
	}
	last := closing[n-1]
	bytes := 0
	for _, e := range closing {
		bytes += window.Size(e)
	}
	err = w.Store.SaveWindow(ctx, protocol.JudgedWindow{
		Lineage: w.Lineage,
		From:    w.openedAt, To: last.Commit,
		FirstCommitAt: closing[0].CommitTime.Time(), LastCommitAt: last.CommitTime.Time(),
		Transactions: n, Bytes: bytes, ClosedBy: reason,
		SnapshotBefore: w.beforeID, SnapshotAfter: afterID,
		Relations: Relations(closing, w.before),
		Findings:  judge.Findings(judged),
	})
	if err != nil {
		return err
	}

	w.openedAt = last.Commit
	w.open = append([]evidence.Envelope(nil), w.open[n:]...)
	w.openBytes = 0
	for _, e := range w.open {
		w.openBytes += window.Size(e)
	}
	w.before, w.beforeID = nil, ""
	if w.Accepted != nil {
		w.Accepted(last.Commit)
	}

	if err = w.review(ctx, cfg, last); err != nil {
		return err
	}
	return w.prune(ctx, last)
}

// Relations counts what a window saw of each relation, in name order so the
// same window always serialises the same way.
func Relations(envelopes []evidence.Envelope, before map[string]int) []protocol.RelationCounts {
	byName := map[string]*protocol.RelationCounts{}
	for _, e := range envelopes {
		for _, c := range e.Changes {
			rel := c.Schema + "." + c.Table
			r := byName[rel]
			if r == nil {
				r = &protocol.RelationCounts{Relation: rel}
				if n, ok := before[rel]; ok {
					size := n
					r.SizeBefore = &size
				}
				byName[rel] = r
			}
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
func (w *Windower) review(ctx context.Context, cfg rules.Config, now evidence.Envelope) error {
	standing, err := w.standing(ctx, now)
	if err != nil {
		return err
	}
	for _, f := range standing {
		if f.To.Ordinal >= now.Commit.Ordinal {
			continue
		}
		run, readErr := w.Ledger.Since(ctx, w.SourceID, w.Lineage, f.From, 0)
		if readErr != nil {
			return fmt.Errorf("read ledger for review: %w", readErr)
		}
		original, later, whole := splitForReview(run, f, now)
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

// splitForReview divides what the ledger holds after a finding's start into
// the finding's own window and what followed it, up to now. whole is false
// when the ledger holds none of the finding's own window, which review must
// never mistake for a window with nothing in it.
func splitForReview(run []evidence.Envelope, f protocol.UnderReview, now evidence.Envelope) (original, later []evidence.Envelope, whole bool) {
	for _, e := range run {
		switch {
		case e.Commit.Ordinal <= f.To.Ordinal:
			original = append(original, e)
		case e.Commit.Ordinal <= now.Commit.Ordinal:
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
func (w *Windower) standing(ctx context.Context, now evidence.Envelope) ([]protocol.UnderReview, error) {
	since := now.CommitTime.Time().Add(-w.Policy.Review)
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
func (w *Windower) prune(ctx context.Context, now evidence.Envelope) error {
	if w.Pruner == nil {
		return nil
	}
	before := now.Commit
	standing, err := w.standing(ctx, now)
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
