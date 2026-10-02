package content

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// IntegrityCollector keeps complete written values, including inserts. Unlike
// encryption samples these must never be concatenated or truncated. Sampling
// detects damage in observed writes; it never certifies a whole relation clean.
// Limits cover pending and committed transactions together.
type IntegrityCollector struct {
	mu     sync.Mutex
	items  []integrityItem
	bytes  int
	paused bool
}

type integrityItem struct {
	column Column
	value  string
	binary bool
	commit uint64
	rowID  string
}

const (
	IntegrityMaxValues       = 256
	IntegrityMaxColumnValues = 16
	IntegrityMaxValueBytes   = 64 << 10
	IntegrityMaxHeldBytes    = 1 << 20
)

func (c *IntegrityCollector) Observe(change evidence.Change) {
	if change.Operation != evidence.OpInsert && change.Operation != evidence.OpUpdate {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.paused {
		return
	}
	rowID := ""
	if len(change.Key) > 0 && !change.KeyIsWholeRow {
		raw, _ := json.Marshal(change.Key)
		rowID = fmt.Sprintf("%x", sha256.Sum256(raw))
	}
	// Sorting makes the limited sample independent of Go map iteration.
	cols := make([]Column, 0, len(change.New))
	for name := range change.New {
		cols = append(cols, Column{change.Schema + "." + change.Table, name})
	}
	sortColumns(cols)
	for _, col := range cols {
		count := 0
		for _, i := range c.items {
			if i.column == col {
				count++
			}
		}
		if count >= IntegrityMaxColumnValues {
			continue
		}
		v := change.New[col.Column]
		if v == nil || len(*v) == 0 || len(*v) > IntegrityMaxValueBytes {
			continue
		}
		if len(c.items) >= IntegrityMaxValues || c.bytes+len(*v) > IntegrityMaxHeldBytes {
			continue
		}
		c.items = append(c.items, integrityItem{column: col, value: *v, binary: change.BinaryColumns[col.Column], rowID: rowID})
		c.bytes += len(*v)
	}
}

func (c *IntegrityCollector) Commit(ordinal uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, i := range c.items {
		if i.commit == ordinal {
			c.drop(func(i integrityItem) bool { return i.commit == 0 })
			return
		}
	}
	for i := range c.items {
		if c.items[i].commit == 0 {
			c.items[i].commit = ordinal
		}
	}
}

func (c *IntegrityCollector) Discard() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop(func(i integrityItem) bool { return i.commit == 0 })
}

func (c *IntegrityCollector) Pause() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused, c.items, c.bytes = true, nil, 0
}

func (c *IntegrityCollector) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.paused = false
}

func (c *IntegrityCollector) Take(through uint64) map[Column][]IntegrityValue {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[Column][]IntegrityValue{}
	c.drop(func(i integrityItem) bool {
		if i.commit == 0 || i.commit > through {
			return false
		}
		out[i.column] = append(out[i.column], IntegrityValue{Value: i.value, Binary: i.binary, RowID: i.rowID, Commit: i.commit})
		return true
	})
	return out
}

func (c *IntegrityCollector) drop(remove func(integrityItem) bool) {
	kept := make([]integrityItem, 0, len(c.items))
	for _, i := range c.items {
		if remove(i) {
			c.bytes -= len(i.value)
		} else {
			kept = append(kept, i)
		}
	}
	c.items = kept
}
