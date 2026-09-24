package windower

import (
	"encoding/json"
	"os"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
)

// A size sample is PostgreSQL's estimate, pg_class.reltuples, and the
// estimate moves only when the table is vacuumed or analysed. After a DELETE
// of every row, the samples keep reading the old size until autovacuum or
// autoanalyze reaches the table, which can be many minutes and several
// windows later. The window the DELETE is in is judged correctly: its own
// removals account for whatever the samples show. The trouble is the next
// one. Its before sample still reads the old size, its after sample, taken
// once autoanalyze has run, reads the new one, and nothing inside it removed
// anything, so the difference read as rows that vanished with no event. That
// is a data-loss signal for rows the stream carried, which is the worst
// false signal this product can raise. Measured on the bench rig: a DELETE of
// 1,000,000 rows, then an INSERT of 500,000, and the INSERT's window reported
// 500,000 rows gone.
//
// A silent collapse must mean rows left that the stream did NOT carry. So
// the removals a before sample does not reflect, the ones the stream carried
// after the estimate was made and before the window opened, are credited
// against the shrink as though the window had carried them itself. The
// estimate's own time, not the time it was read, is what decides: the sample
// says when PostgreSQL last computed each estimate (sizes.Estimate).
//
// This cannot hide a real invisible loss. Only removals the stream actually
// carried are credited, each once, and whatever else left is still a gap: a
// relation that lost 300 rows to a DELETE and then 700 to a dropped
// partition before it was analysed still reports 700 unexplained. Where the
// estimate's time is unknown every logged removal is credited, and a removal
// in a window that straddles the estimate is credited whole; both err toward
// crediting a little too much rather than inventing a loss.

// removal is what one judged window's stream carried out of one relation.
type removal struct {
	Relation string `json:"relation"`
	// Last is the window's last commit: the removals happened by then.
	Last      time.Time `json:"last"`
	Deleted   int64     `json:"deleted"`
	Truncated bool      `json:"truncated,omitempty"`
}

// The log is bounded. A relation that had rows removed is vacuumed or
// analysed long before a week has passed; a week of entries is some
// thousands at most, since one is kept per relation per window, not per row.
const (
	historyKept = 7 * 24 * time.Hour
	historyMax  = 10_000
)

// carriedBefore is, per relation in before, the rows the stream carried out
// of it after before's estimate was made, in windows already judged.
func (w *Windower) carriedBefore(before sizes.Estimate) map[string]int64 {
	var out map[string]int64
	for _, r := range w.history {
		size, sized := before.Rows[r.Relation]
		if !sized {
			continue
		}
		if at, known := before.EstimatedAt[r.Relation]; known && !r.Last.After(at) {
			continue // the estimate already reflects it
		}
		if out == nil {
			out = map[string]int64{}
		}
		if r.Truncated {
			// Everything the estimate counted was removed, whatever the
			// deletes add up to.
			out[r.Relation] = max(out[r.Relation], int64(size))
			continue
		}
		out[r.Relation] += r.Deleted
	}
	return out
}

// remember adds what a judged window removed to the log.
func (w *Windower) remember(relations []protocol.RelationCounts, last time.Time) {
	changed := false
	for _, r := range relations {
		if r.Deleted == 0 && !r.Truncated {
			continue
		}
		w.history = append(w.history, removal{Relation: r.Relation, Last: last, Deleted: int64(r.Deleted), Truncated: r.Truncated})
		changed = true
	}
	if !changed {
		return
	}
	keep := 0
	for keep < len(w.history) && (len(w.history)-keep > historyMax || last.Sub(w.history[keep].Last) > historyKept) {
		keep++
	}
	w.history = append([]removal(nil), w.history[keep:]...)
	w.saveHistory()
}

// loadHistory reads the log kept by a previous process, once. A log that is
// missing or unreadable starts empty: the worst that costs is the false gap
// this exists to prevent, for relations not yet analysed since the restart.
func (w *Windower) loadHistory() {
	if w.historyLoaded || w.HistoryPath == "" {
		return
	}
	w.historyLoaded = true
	b, err := os.ReadFile(w.HistoryPath)
	if err != nil {
		return
	}
	if err := json.Unmarshal(b, &w.history); err != nil {
		w.history = nil
		w.logf("the removal log at %s is unreadable and starts empty: %v", w.HistoryPath, err)
	}
}

// saveHistory writes the log whole, through a temporary file, so a crash
// leaves the old log or the new one and never half of either.
func (w *Windower) saveHistory() {
	if w.HistoryPath == "" {
		return
	}
	b, err := json.Marshal(w.history)
	if err == nil {
		tmp := w.HistoryPath + ".tmp"
		if err = os.WriteFile(tmp, b, 0o600); err == nil {
			err = os.Rename(tmp, w.HistoryPath)
		}
	}
	if err != nil {
		w.logf("keeping the removal log at %s: %v", w.HistoryPath, err)
	}
}
