package corpus

import (
	"fmt"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Builder assembles a scenario's envelopes.
//
// Positions advance automatically, so a scenario reads as a sequence of
// transactions at times rather than as bookkeeping. Commit time is given
// explicitly for every transaction, because commit time governs ordering and
// windows and a scenario about periodicity is a scenario about its timestamps.
type Builder struct {
	sourceID  string
	lineage   string
	ordinal   uint64
	envelopes []evidence.Envelope

	// tables records the row count each table held before the scenario ran.
	// Proportion is the primary signal and a row count without a denominator is
	// not a signal, so a scenario that omits this is incomplete.
	tables      map[string]int
	tablesAfter map[string]int
}

func NewBuilder(sourceID string) *Builder {
	return &Builder{
		sourceID: sourceID,
		lineage:  "1",
		ordinal:  0x1000,
		tables:   map[string]int{},
	}
}

// Table declares how many rows a table held before the scenario. Deleting
// 400,000 rows is 92% of one table and 0.4% of another.
func (b *Builder) Table(schema, table string, rows int) *Builder {
	b.tables[schema+"."+table] = rows
	return b
}

// Tables returns the declared sizes, for the manifest.
func (b *Builder) Tables() map[string]int { return b.tables }

// TableAfter declares a relation's size AFTER the scenario, where it differs
// from what the stream accounts for.
//
// It exists for exactly one situation and should not be used for any other: a
// relation that lost rows the stream never carried. PostgreSQL does not
// replicate DDL, so a dropped or detached partition empties a table and emits
// nothing, and without a declared after-size the corpus cannot express the
// difference between that and a quiet night. Scenarios whose size change is fully
// explained by their own events must NOT declare one — deriving it would make the
// fixture assert what the code computes, which tests nothing.
func (b *Builder) TableAfter(schema, table string, rows int) *Builder {
	if b.tablesAfter == nil {
		b.tablesAfter = map[string]int{}
	}
	b.tablesAfter[schema+"."+table] = rows
	return b
}

// TablesAfter returns the declared after-sizes, for the manifest. Nil unless a
// scenario declared one.
func (b *Builder) TablesAfter() map[string]int { return b.tablesAfter }

// Tx appends one committed transaction at the given commit time.
func (b *Builder) Tx(commitTime string, fn func(*Tx)) *Builder {
	ts, err := evidence.NewTimestampFromLayout(commitTime)
	if err != nil {
		panic(fmt.Sprintf("scenario commit time %q: %v", commitTime, err))
	}

	tx := &Tx{}
	fn(tx)
	if len(tx.changes) == 0 {
		panic("scenario transaction produced no changes; an empty transaction is not evidence")
	}

	begin := b.ordinal
	// One position unit per change plus a little, so begin and commit differ
	// the way they would on a real source.
	b.ordinal += uint64(len(tx.changes)) + 8

	b.envelopes = append(b.envelopes, evidence.Envelope{
		SchemaVersion:  evidence.SchemaVersion,
		SourceID:       b.sourceID,
		SourceType:     evidence.SourcePostgreSQL,
		Lineage:        b.lineage,
		TransactionRef: fmt.Sprintf("%d", 100000+len(b.envelopes)),
		Begin:          position(begin),
		Commit:         position(b.ordinal),
		CommitTime:     ts,
		Changes:        tx.changes,
	})
	return b
}

func (b *Builder) Envelopes() []evidence.Envelope { return b.envelopes }

// Spent reports the keys a relation no longer holds, given the transactions
// built so far. Pass it to a key generator so a draw cannot take a row that is
// already gone.
//
// Read from the builder's own evidence rather than tracked beside it, for the
// same reason `remainingRows` is: a scenario assembled from several segments
// must size the later ones against what the earlier ones left, and a number
// restated in two places drifts the first time either one changes. Rows the
// scenario re-inserted are live again and are absent here, so a reseed is
// unaffected.
func (b *Builder) Spent(schema, table string) map[string]bool {
	return spentKeys(b.tables, b.envelopes, schema, table)
}

// Adopt replaces the builder's transactions with an already-composed stream,
// keeping the declared table sizes. It is how a scenario assembled from several
// segments reports itself as one run.
func (b *Builder) Adopt(envelopes []evidence.Envelope) *Builder {
	b.envelopes = envelopes
	return b
}

func position(ordinal uint64) evidence.Position {
	return evidence.Position{
		Raw:     fmt.Sprintf("%X/%X", ordinal>>32, ordinal&0xFFFFFFFF),
		Ordinal: ordinal,
	}
}

// Tx accumulates the changes of one transaction, in order.
type Tx struct{ changes []evidence.Change }

func (t *Tx) add(c evidence.Change) {
	c.Seq = len(t.changes)
	t.changes = append(t.changes, c)
}

// Delete removes rows by key. A delete carries only replica-identity columns on
// a default-configured database, which is why no old values are supplied: the
// corpus must not describe evidence the stream would not actually carry.
func (t *Tx) Delete(schema, table string, keys []string) {
	for _, k := range keys {
		key := k
		t.add(evidence.Change{
			Operation: evidence.OpDelete, Schema: schema, Table: table,
			Key: map[string]*string{"id": &key},
		})
	}
}

// DeleteComposite removes rows keyed on more than one column, which is the norm
// on partitioned and multi-tenant tables and which the corpus did not cover.
func (t *Tx) DeleteComposite(schema, table, tenant string, keys []string) {
	for _, k := range keys {
		id, tenantID := k, tenant
		t.add(evidence.Change{
			Operation: evidence.OpDelete, Schema: schema, Table: table,
			Key: map[string]*string{"tenant_id": &tenantID, "id": &id},
		})
	}
}

// Insert adds a row. Insert messages always carry the new tuple regardless of
// replica identity, which is why value-based signals on inserts need no
// customer-side configuration.
func (t *Tx) Insert(schema, table string, row map[string]string) {
	values := make(map[string]*string, len(row))
	for k, v := range row {
		value := v
		values[k] = &value
	}
	key := row["id"]
	t.add(evidence.Change{
		Operation: evidence.OpInsert, Schema: schema, Table: table,
		Key: map[string]*string{"id": &key},
		New: values,
	})
}

// InsertNullable adds a row that may hold SQL NULLs.
//
// Insert takes map[string]string and therefore CANNOT EXPRESS A NULL, which is
// why the corpus contained none: 67,276 columns across every scenario and not
// one of them null (#118). The three-state contract -- absent, nil, value -- is
// the stated reason a binary decoder beats a text one, and the corpus could not
// exhibit the distinction it rests on. A mutation collapsing nil into absent
// passed the entire 1,561-transaction round-trip.
//
// A nil value here is SQL NULL. Omitting a column entirely is the third state
// and means it was not captured.
func (t *Tx) InsertNullable(schema, table string, row map[string]*string) {
	values := make(map[string]*string, len(row))
	for k, v := range row {
		if v == nil {
			values[k] = nil
			continue
		}
		value := *v
		values[k] = &value
	}
	key := ""
	if id, ok := row["id"]; ok && id != nil {
		key = *id
	}
	k := key
	t.add(evidence.Change{
		Operation: evidence.OpInsert, Schema: schema, Table: table,
		Key: map[string]*string{"id": &k},
		New: values,
	})
}

// UpdateToNull sets a column to SQL NULL, which is what anonymising a record
// looks like on the wire: the row survives and a value is gone.
//
// The key column is never null. A NULL key identifies nothing -- WHERE id IS
// NULL is exactly as useless as no key at all -- and internal/pgoutput refuses
// to emit one, so a fixture containing one would describe a stream the live
// path cannot produce.
func (t *Tx) UpdateToNull(schema, table string, keys []string, column string) {
	for _, k := range keys {
		key := k
		t.add(evidence.Change{
			Operation: evidence.OpUpdate, Schema: schema, Table: table,
			Key: map[string]*string{"id": &key},
			New: map[string]*string{"id": &key, column: nil},
		})
	}
}

// Update rewrites a column. Old values are supplied only when the scenario is
// explicitly about a table configured to publish them.
func (t *Tx) Update(schema, table string, keys []string, column, value string) {
	for _, k := range keys {
		key, v := k, value
		t.add(evidence.Change{
			Operation: evidence.OpUpdate, Schema: schema, Table: table,
			Key: map[string]*string{"id": &key},
			New: map[string]*string{"id": &key, column: &v},
		})
	}
}

// Truncate empties a table. It carries no rows and no count: the stream reports
// that a table was truncated, never how much it held.
func (t *Tx) Truncate(schema, table string) {
	t.add(evidence.Change{Operation: evidence.OpTruncate, Schema: schema, Table: table})
}

// Overwrite replaces several columns of each row, carrying BOTH images.
//
// The shape of encryption in place: the rows are all still there and their
// contents are gone. Both images are emitted because PostgreSQL sends the old
// row only under REPLICA IDENTITY FULL, and without it no column comparison is
// possible -- a scenario built without old images would exercise the detector's
// blind path rather than its discriminator.
func (t *Tx) Overwrite(schema, table string, keys []string, columns map[string]string) {
	for _, k := range keys {
		key := k
		old := map[string]*string{"id": &key}
		nw := map[string]*string{"id": &key}
		for col, replacement := range columns {
			before, after := "v-"+key+"-"+col, replacement+"-"+key
			old[col], nw[col] = &before, &after
		}
		t.add(evidence.Change{
			Operation: evidence.OpUpdate, Schema: schema, Table: table,
			Key: map[string]*string{"id": &key}, Old: old, New: nw,
		})
	}
}
