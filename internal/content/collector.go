package content

import (
	"sort"
	"sync"
)

// Collector holds a bounded sample of the values the stream rewrote, in
// memory only, until the window that holds them closes.
//
// THE AGENT'S LEDGER NEVER HOLDS ROW CONTENTS (package minimize), and this
// does not change that. The values an analyser needs are taken from each
// change as it is decoded, BEFORE it is minimised, and kept here -- never
// written to the ledger, never sent to the server. The window that closes
// takes its values out, and they are gone once the analyser has answered.
//
// Bounded twice, and deterministically. Each column keeps at most PerColumn
// bytes and all columns together at most Total; when either would be crossed,
// the column drops every other value it holds and from then on keeps one value
// in twice as many. What survives is still spread across everything the
// column saw, which is what an analyser that reads a bounded prefix needs,
// and the same stream always leaves the same sample.
//
// Keyed by commit. The stream delivers a transaction's changes and then its
// commit, one transaction at a time, so what arrives between two commits
// belongs to the second. A transaction delivered twice -- the stream resumes
// from the last acknowledged position after a restart -- is recognised by its
// commit and kept once.
//
// What a restart loses: values seen before it, for a window still open across
// it. That window is judged on what arrived after, which may be nothing, and
// then it is judged as it would be with no analyser: never silenced, only not
// raised.
type Collector struct {
	PerColumn int
	Total     int

	mu      sync.Mutex
	pending map[Column]*pendingColumn
	cols    map[Column]*column
	seen    map[uint64]bool
	held    int
	paused  bool
}

type column struct {
	items   []item
	stride  int // keep one value in stride
	skipped int // values passed over since the last one kept
	bytes   int
	thinned bool
}

// pendingColumn is one column's values in the transaction not yet committed,
// thinned the same way, so one transaction rewriting millions of rows before
// it commits is bounded too.
type pendingColumn struct {
	values  []string
	stride  int
	skipped int
	bytes   int
	thinned bool
}

type item struct {
	commit uint64
	value  string
}

// NewCollector returns a collector holding at most perColumn bytes of any one
// column and total bytes altogether.
func NewCollector(perColumn, total int) *Collector {
	return &Collector{
		PerColumn: perColumn, Total: total,
		pending: map[Column]*pendingColumn{},
		cols:    map[Column]*column{},
		seen:    map[uint64]bool{},
	}
}

// Observe records the values one change rewrote, for the transaction whose
// commit arrives next.
func (c *Collector) Observe(values map[Column]string) {
	if len(values) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paused {
		return
	}
	for col, v := range values {
		p := c.pending[col]
		if p == nil {
			p = &pendingColumn{stride: 1}
			c.pending[col] = p
		}
		if p.skipped+1 < p.stride {
			p.skipped++
			p.thinned = true
			continue
		}
		p.skipped = 0
		p.values = append(p.values, v)
		p.bytes += len(v)
		for p.bytes > c.PerColumn && len(p.values) > 1 {
			kept, bytes := p.values[:0], 0
			for i, x := range p.values {
				if i%2 == 0 {
					kept = append(kept, x)
					bytes += len(x)
				}
			}
			p.values, p.bytes = kept, bytes
			p.stride *= 2
			p.thinned = true
		}
	}
}

// Commit files everything observed since the last commit under this one.
// A commit already filed discards what was observed: it is a redelivery.
func (c *Collector) Commit(ordinal uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	pending := c.pending
	c.pending = map[Column]*pendingColumn{}
	if c.seen[ordinal] {
		return
	}
	c.seen[ordinal] = true
	cols := make([]Column, 0, len(pending))
	for col := range pending {
		cols = append(cols, col)
	}
	sortColumns(cols)
	for _, col := range cols {
		p := pending[col]
		for _, v := range p.values {
			c.add(col, ordinal, v)
		}
		if p.thinned {
			if s := c.cols[col]; s != nil {
				s.thinned = true
			}
		}
	}
}

// Pause drops every value held, committed or not, and ignores what is
// observed until Resume. It is how content analysis is turned off while the
// stream runs: values sampled while it was on must not stay in memory while
// it is off, nor be judged if it is turned back on before their window
// closes. Under the collector's own lock, so a change being decoded as it is
// paused cannot slip a value in after the clear.
//
// What was seen stays: a transaction redelivered after Resume is still kept
// once, and only what arrives after Resume is sampled.
func (c *Collector) Pause() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused = true
	c.pending = map[Column]*pendingColumn{}
	c.cols = map[Column]*column{}
	c.held = 0
}

// Resume samples again from the next observed value.
func (c *Collector) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused = false
}

// Discard drops what was observed for a transaction that will not commit
// here: the stream ended mid-transaction.
func (c *Collector) Discard() {
	c.mu.Lock()
	c.pending = map[Column]*pendingColumn{}
	c.mu.Unlock()
}

// Take removes and returns every value filed under a commit at or before
// through, and which columns were thinned to get there. A column that was
// thinned carries a sample of the window, and its verdict must say so.
func (c *Collector) Take(through uint64) (map[Column][]string, map[Column]bool) {
	values, thinned, _ := c.TakeWithCommits(through)
	return values, thinned
}

// Span is the earliest and latest commit, by ordinal, that contributed a
// value to what Take returned for one column. On a thinned column these are
// the earliest and latest the sample kept: a transaction outside them may
// also have written to the column and been passed over.
type Span struct {
	First, Last uint64
}

// TakeWithCommits is Take, and for each column the span of commits its
// values came from. Ordinals only; the caller maps them to transactions.
func (c *Collector) TakeWithCommits(through uint64) (map[Column][]string, map[Column]bool, map[Column]Span) {
	c.mu.Lock()
	defer c.mu.Unlock()
	values := map[Column][]string{}
	thinned := map[Column]bool{}
	spans := map[Column]Span{}
	for col, s := range c.cols {
		keep := s.items[:0]
		for _, it := range s.items {
			if it.commit <= through {
				values[col] = append(values[col], it.value)
				sp, seen := spans[col]
				if !seen || it.commit < sp.First {
					sp.First = it.commit
				}
				if it.commit > sp.Last {
					sp.Last = it.commit
				}
				spans[col] = sp
				c.held -= len(it.value)
				s.bytes -= len(it.value)
				continue
			}
			keep = append(keep, it)
		}
		if len(values[col]) > 0 && s.thinned {
			thinned[col] = true
		}
		s.items = keep
		if len(s.items) == 0 {
			delete(c.cols, col)
		}
	}
	for ord := range c.seen {
		if ord <= through {
			delete(c.seen, ord)
		}
	}
	return values, thinned, spans
}

// Held is how many bytes of values are held, for a log line.
func (c *Collector) Held() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.held
}

func (c *Collector) add(col Column, commit uint64, v string) {
	s := c.cols[col]
	if s == nil {
		s = &column{stride: 1}
		c.cols[col] = s
	}
	if s.skipped+1 < s.stride {
		s.skipped++
		s.thinned = true
		return
	}
	s.skipped = 0
	s.items = append(s.items, item{commit, v})
	s.bytes += len(v)
	c.held += len(v)
	for s.bytes > c.PerColumn && len(s.items) > 1 {
		c.thin(s)
	}
	for c.held > c.Total {
		if !c.thin(c.largest()) {
			break
		}
	}
}

// thin drops every other value a column holds and halves how often it keeps
// one. False when there is nothing left to drop.
func (c *Collector) thin(s *column) bool {
	if s == nil || len(s.items) < 2 {
		return false
	}
	kept := s.items[:0]
	bytes := 0
	for i, it := range s.items {
		if i%2 == 0 {
			kept = append(kept, it)
			bytes += len(it.value)
		}
	}
	c.held -= s.bytes - bytes
	s.items, s.bytes = kept, bytes
	s.stride *= 2
	s.thinned = true
	return true
}

func (c *Collector) largest() *column {
	cols := make([]Column, 0, len(c.cols))
	for col := range c.cols {
		cols = append(cols, col)
	}
	sortColumns(cols)
	var best *column
	for _, col := range cols {
		if s := c.cols[col]; len(s.items) > 1 && (best == nil || s.bytes > best.bytes) {
			best = s
		}
	}
	return best
}

func sortColumns(cols []Column) {
	sort.Slice(cols, func(i, j int) bool {
		if cols[i].Relation != cols[j].Relation {
			return cols[i].Relation < cols[j].Relation
		}
		return cols[i].Column < cols[j].Column
	})
}
