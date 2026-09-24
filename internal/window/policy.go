// Package window decides where one judged run of the stream ends and the
// next begins.
//
// The prototype never had to: it judged whatever one invocation was handed. A
// service reads a stream that does not end, and every rule it applies is a
// statement about a window (rows deleted per window, share of a table removed
// in a window), so where a window closes is part of what a finding means.
//
// Windows are cut on COMMIT time, never on arrival time. After an outage the
// backlog arrives in a burst; cutting on arrival would fuse a day of history
// into one window, or, replayed slowly, shred one transaction storm into many.
// Cut on commit time, the same stream always yields the same windows, however
// and whenever it is read.
package window

import (
	"fmt"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Policy is the rule for closing a window.
type Policy struct {
	// Idle closes a window when the database commits nothing for this long.
	// It is what separates one night's purge from the next.
	Idle time.Duration

	// MaxSpan closes a window that has run this long without going idle, so a
	// database that is never quiet is still judged, and a finding is never
	// more than this far behind the destruction it reports.
	MaxSpan time.Duration

	// MaxTransactions bounds how much one window holds in memory while it is
	// judged. It is a safety limit, not a tuning knob: reaching it is logged.
	MaxTransactions int

	// MaxBytes bounds the same thing by size. A window is judged DECODED, and
	// a decoded change costs several times its wire bytes (a map per column,
	// three maps per change), so a transaction count is no bound on memory
	// at all: 360,000 rows of a bulk load fit well under MaxTransactions and
	// took the pod past its memory limit. Found on develop the first time a
	// seed-sized load went through the stream, and since the window is rebuilt
	// from the ledger on every restart, the pod died the same way each time.
	// MaxBytes counts canonical envelope bytes, which the ledger stores and
	// the windower has in hand, so it is exact and costs nothing to keep.
	MaxBytes int

	// Review is how long after a finding later activity may still explain it.
	// See Explained.
	Review time.Duration
}

// DefaultPolicy is the policy the corpus was measured under.
//
// Short windows keep a finding close behind the destruction it reports: a
// mass delete is on the record within a minute of the database going quiet,
// and within fifteen however busy it stays. What short windows cost is the
// reload that arrives late. An ETL job that empties a table and refills it
// twenty minutes later is, for those twenty minutes, indistinguishable from an
// attack, and with the two halves in different windows the refill is never
// seen. Measured against the corpus, that turns ben-12 into a false positive
// under every idle period shorter than an hour.
//
// Waiting an hour to report anything is the wrong fix. Review is the right
// one: report at once, keep looking, and mark the finding explained if the
// rows come back. A review period of thirty minutes is the shortest that
// restores the corpus baseline exactly (eight findings, one named accepted
// false positive, no attack explained away); an hour is twice that.
// TestThePolicyHoldsTheCorpusBaseline is the measurement, kept as a gate.
func DefaultPolicy() Policy {
	return Policy{
		Idle:            time.Minute,
		MaxSpan:         15 * time.Minute,
		MaxTransactions: 250_000,
		MaxBytes:        64 << 20,
		Review:          time.Hour,
	}
}

// Reasons a window closed, as recorded on every finding.
func (p Policy) idleReason() string    { return fmt.Sprintf("idle %s", p.Idle) }
func (p Policy) maxSpanReason() string { return fmt.Sprintf("open %s", p.MaxSpan) }

const (
	maxTransactionsReason = "transaction limit"
	maxBytesReason        = "size limit"
)

// Closes reports whether a window that began at first and last saw a commit
// at last must close before a transaction committed at next joins it, and why.
func (p Policy) Closes(first, last, next time.Time, transactions, bytes int) (string, bool) {
	switch {
	case p.Idle > 0 && next.Sub(last) > p.Idle:
		return p.idleReason(), true
	case p.MaxSpan > 0 && next.Sub(first) > p.MaxSpan:
		return p.maxSpanReason(), true
	case p.MaxTransactions > 0 && transactions >= p.MaxTransactions:
		return maxTransactionsReason, true
	case p.MaxBytes > 0 && bytes >= p.MaxBytes:
		return maxBytesReason, true
	}
	return "", false
}

// ClosesAt reports whether an open window must close now, with nothing further
// having arrived. now must be a time the SOURCE is known to have reached (its
// last keepalive), not this process's clock: a stream that is merely behind
// has not gone idle, however long ago its last transaction committed.
func (p Policy) ClosesAt(first, last, now time.Time) (string, bool) {
	switch {
	case p.Idle > 0 && now.Sub(last) > p.Idle:
		return p.idleReason(), true
	case p.MaxSpan > 0 && now.Sub(first) > p.MaxSpan:
		return p.maxSpanReason(), true
	}
	return "", false
}

// Window is a closed run of transactions, in commit order.
type Window struct {
	Envelopes []evidence.Envelope
	ClosedBy  string
}

// Split cuts a finished run of evidence into the windows the policy would
// have produced reading it live. endReason is recorded on the final window,
// which nothing closed but the end of the input.
func Split(envelopes []evidence.Envelope, p Policy, endReason string) []Window {
	sorted := evidence.SortedByCommit(envelopes)
	var (
		out     []Window
		current []evidence.Envelope
		bytes   int
	)
	for _, e := range sorted {
		if len(current) > 0 {
			first := current[0].CommitTime.Time()
			last := current[len(current)-1].CommitTime.Time()
			if reason, closes := p.Closes(first, last, e.CommitTime.Time(), len(current), bytes); closes {
				out = append(out, Window{Envelopes: current, ClosedBy: reason})
				current, bytes = nil, 0
			}
		}
		current = append(current, e)
		bytes += Size(e)
	}
	if len(current) > 0 {
		out = append(out, Window{Envelopes: current, ClosedBy: endReason})
	}
	return out
}

// Size is what an envelope costs the window, as its canonical wire bytes. It
// is the same number the ledger stored, so a window rebuilt from the ledger
// after a restart is bounded exactly as it was the first time.
func Size(e evidence.Envelope) int {
	b, err := evidence.Marshal(e)
	if err != nil {
		return 0
	}
	return len(b)
}
