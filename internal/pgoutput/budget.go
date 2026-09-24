package pgoutput

import (
	"sort"
	"unsafe"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Budget bounds how much of one open transaction a Stream holds.
//
// Bytes is the in-memory size, estimated by heldBytes, past which the open
// transaction stops being held change by change and is counted instead; see
// evidence.CountsOnly. Zero means no bound, which is what quell-stream wants:
// its ledger is the evidence, on the operator's own machine, and a record of
// counts is not evidence it can hand anyone.
//
// MemoryLimit is carried onto the record so a reader can see what the budget
// was derived from. It changes nothing here.
type Budget struct {
	Bytes       int64
	MemoryLimit int64
}

// changeBytes is one evidence.Change in the transaction's slice.
var changeBytes = int64(unsafe.Sizeof(evidence.Change{}))

// heldBytes estimates what one change costs to hold, as it is held: in the
// open transaction's slice, with its maps.
//
// An estimate, and deliberately a high one, because it decides when to stop
// holding and an estimate that runs low is an out-of-memory kill. Measured
// against the heap by TestTheEstimateIsNotLowerThanTheHeap, minimised: a
// DELETE by integer key costs about 430 bytes held, an INSERT or UPDATE 705,
// an INSERT under REPLICA IDENTITY FULL 1,170, and the estimate is 1.03 to
// 1.10 times each. The test fails below 1 and above 1.6.
//
// Where the numbers come from:
//
//   - the Change itself, half again for the slice's spare capacity and the
//     copy made each time it grows;
//   - each map: Go's swiss-table map is a 48-byte header and groups of eight
//     slots, each slot a 16-byte string key and an 8-byte pointer, so one
//     group is 200 bytes (208 by size class) and eight entries fit in it;
//   - each non-NULL value: its 16-byte string header, allocated because the
//     map holds a pointer, and its bytes rounded up to the allocator's 16;
//   - each warning: its struct and its text.
//
// Column names are not counted. They are the relation's own strings, shared
// by every change decoded against it.
func heldBytes(c evidence.Change) int64 {
	n := changeBytes * 3 / 2
	for _, m := range [...]map[string]*string{c.Key, c.Old, c.New} {
		if m == nil {
			continue
		}
		groups := (int64(len(m)) + 7) / 8
		n += 48 + groups*208
		for _, v := range m {
			if v != nil {
				n += 16 + (int64(len(*v))+15)/16*16
			}
		}
	}
	for _, w := range c.Warnings {
		n += int64(unsafe.Sizeof(w)) + int64(len(w.Code)+len(w.Detail))
	}
	return n
}

// valueBytes is the bytes of column values a tuple carried.
func valueBytes(t *Tuple) int64 {
	if t == nil {
		return 0
	}
	var n int64
	for _, v := range t.Values {
		n += int64(len(v.Text))
	}
	return n
}

// tally is the open transaction counted per relation. It is kept from BEGIN
// whenever a budget is set, not only once the budget is crossed: the bytes of
// values seen before the switch are gone by then, because what is held is
// minimised.
type tally struct {
	index     map[tallyKey]int
	relations []evidence.RelationCount
	changes   int
	values    int64
	held      int64 // estimated bytes to hold the whole transaction
}

// tallyKey is a relation as a change names it. The name is part of the key
// because a relation can be redefined mid-transaction, and each change is
// counted under the name it was decoded with, as a held change would be.
type tallyKey struct {
	oid           uint32
	schema, table string
}

func (t *tally) reset() {
	clear(t.index)
	t.relations = t.relations[:0]
	t.changes, t.values, t.held = 0, 0, 0
}

func (t *tally) add(c evidence.Change, values int64) {
	if t.index == nil {
		t.index = map[tallyKey]int{}
	}
	k := tallyKey{oid: c.RelationOID, schema: c.Schema, table: c.Table}
	i, ok := t.index[k]
	if !ok {
		i = len(t.relations)
		t.index[k] = i
		t.relations = append(t.relations, evidence.RelationCount{Schema: c.Schema, Table: c.Table, RelationOID: c.RelationOID})
	}
	r := &t.relations[i]
	switch c.Operation {
	case evidence.OpInsert:
		r.Inserted++
	case evidence.OpUpdate:
		r.Updated++
	case evidence.OpDelete:
		r.Deleted++
	case evidence.OpTruncate:
		r.Truncated++
	}
	r.ValueBytes += values
	t.changes++
	t.values += values
}

// countsOnly is the record of a transaction the tally describes.
func (t *tally) countsOnly(b Budget) *evidence.CountsOnly {
	rels := make([]evidence.RelationCount, len(t.relations))
	copy(rels, t.relations)
	sort.Slice(rels, func(i, j int) bool {
		if rels[i].Schema != rels[j].Schema {
			return rels[i].Schema < rels[j].Schema
		}
		if rels[i].Table != rels[j].Table {
			return rels[i].Table < rels[j].Table
		}
		return rels[i].RelationOID < rels[j].RelationOID
	})
	return &evidence.CountsOnly{
		Reason:           evidence.ReasonTooLarge,
		Changes:          t.changes,
		ValueBytes:       t.values,
		HeldBytes:        t.held,
		BudgetBytes:      b.Bytes,
		MemoryLimitBytes: b.MemoryLimit,
		Relations:        rels,
	}
}
