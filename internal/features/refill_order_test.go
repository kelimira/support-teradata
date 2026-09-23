package features_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

func tx(ops ...evidence.Change) evidence.Envelope {
	for i := range ops {
		ops[i].Seq = i
		ops[i].Schema, ops[i].Table = "public", "orders"
	}
	return evidence.Envelope{Changes: ops}
}

// op builds one change with an identity, because refill is measured by
// identity: which rows left and which came back. A keyless fixture cannot
// express "the same row returned" and the evidence contract requires a key on
// a DELETE anyway, so these now look like real evidence.
func op(o evidence.Operation, id int) evidence.Change {
	key := strconv.Itoa(id)
	c := evidence.Change{Operation: o, Key: map[string]*string{"id": &key}}
	if o == evidence.OpInsert {
		c.New = map[string]*string{"id": &key}
	}
	return c
}

// n makes count changes with keys 1..count, so two calls with the same count
// describe THE SAME ROWS -- which is what a genuine reload does.
func n(o evidence.Operation, count int) []evidence.Change {
	return from(o, 1, count)
}

// from makes count changes starting at a chosen key, for describing traffic
// that is disjoint from a deletion rather than a reload of it.
func from(o evidence.Operation, start, count int) []evidence.Change {
	out := make([]evidence.Change, count)
	for i := range out {
		out[i] = op(o, start+i)
	}
	return out
}

// "DELETE THEN REFILL" IS A CLAIM ABOUT ORDER.
//
// Dividing window totals made it order-blind, so ordinary insert traffic that
// happened BEFORE an attack counted as refilling it. Measured on mix-01, which
// destroys 96.7% of a table: 165 rows of ordinary business traffic prepended two
// hours earlier moved the ratio from 0.621 to 0.905 and flipped a graded true
// positive to "suppressed, severity none".
func TestInsertsBeforeADeletionDoNotCountAsRefill(t *testing.T) {
	// Ordinary traffic first, then the deletion, nothing after.
	before := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpInsert, 100)...),
		tx(n(evidence.OpDelete, 100)...),
	}, nil)

	if before.RefillRatio != 0 {
		t.Errorf("refill ratio is %v; inserts that preceded the deletion were counted as refilling it", before.RefillRatio)
	}
	if len(before.UnrefilledRelations) != 1 {
		t.Errorf("unrefilled relations is %v, expected the deleted relation to be listed", before.UnrefilledRelations)
	}

	// The same counts in the other order ARE a reload.
	after := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpDelete, 100)...),
		tx(n(evidence.OpInsert, 100)...),
	}, nil)

	if after.RefillRatio != 1 {
		t.Errorf("refill ratio is %v, expected 1 for a genuine delete-then-reload", after.RefillRatio)
	}
	if len(after.UnrefilledRelations) != 0 {
		t.Errorf("unrefilled relations is %v, expected none", after.UnrefilledRelations)
	}
}

// The refill ratio is the MINIMUM across destroyed relations, not the mean.
//
// A mean let one small well-refilled relation vouch for a large unrefilled one:
// measured, a scratch table with 1 delete and 2 inserts (ratio 2.0) beside 95,000
// deletes from an unrefilled orders table averaged to exactly 1.00 and read as a
// clean reload.
func TestOneWellRefilledRelationDoesNotVouchForAnUnrefilledOne(t *testing.T) {
	rel := func(schema, table string, ops []evidence.Change) evidence.Envelope {
		for i := range ops {
			ops[i].Seq, ops[i].Schema, ops[i].Table = i, schema, table
		}
		return evidence.Envelope{Changes: ops}
	}

	s := features.Compute([]evidence.Envelope{
		rel("public", "scratch", n(evidence.OpDelete, 1)),
		rel("public", "scratch", n(evidence.OpInsert, 2)),  // key 1 returns: ratio 1.0
		rel("public", "orders", n(evidence.OpDelete, 500)), // nothing returns: ratio 0.0
	}, nil)

	if s.RefillRatio >= 0.9 {
		t.Errorf("refill ratio is %v; a well-refilled scratch table vouched for 500 unrefilled deletions", s.RefillRatio)
	}
	found := false
	for _, r := range s.UnrefilledRelations {
		if r == "public.orders" {
			found = true
		}
	}
	if !found {
		t.Errorf("unrefilled relations is %v; the unrefilled relation is not named", s.UnrefilledRelations)
	}
}

// Same-microsecond commits are common, and a stable sort resolves ties by INPUT
// order — which is delivery order, the very thing commit-order sorting exists to
// avoid. The tie must break on something intrinsic to the evidence.
func TestSameInstantCommitsOrderByOrdinalNotArrival(t *testing.T) {
	instant := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)
	at := func(ordinal uint64, ops []evidence.Change) evidence.Envelope {
		for i := range ops {
			ops[i].Seq, ops[i].Schema, ops[i].Table = i, "public", "orders"
		}
		return evidence.Envelope{
			Changes: ops, CommitTime: evidence.NewTimestamp(instant),
			Commit: evidence.Position{Ordinal: ordinal},
		}
	}

	del := at(1, n(evidence.OpDelete, 100))
	ins := at(2, n(evidence.OpInsert, 100)) // committed after, same microsecond

	forward := features.Compute([]evidence.Envelope{del, ins}, nil)
	reversed := features.Compute([]evidence.Envelope{ins, del}, nil)

	if forward.RefillRatio != reversed.RefillRatio {
		t.Errorf("delivery order changed the refill ratio: %v vs %v — the tie broke on arrival, not on the ordinal",
			forward.RefillRatio, reversed.RefillRatio)
	}
	if forward.RefillRatio != 1 {
		t.Errorf("refill ratio is %v; the insert committed after the delete and should count as a reload", forward.RefillRatio)
	}
}

// CHURN IS NOT REFILL, and the two answer opposite questions.
//
// Refill asks whether what left came back. Churn asks whether what left had
// only just arrived. A job cycling its own data answers the second and not the
// first, which is why no bar on refill can recognise one -- and why counting
// rows read both as the same thing.
func TestChurnCountsRowsTheWindowCreatedAndThenRemoved(t *testing.T) {
	// Insert 100, then delete those same 100: a job tidying up after itself.
	cycled := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpInsert, 100)...),
		tx(n(evidence.OpDelete, 100)...),
	}, map[string]int{"public.orders": 1000})

	if len(cycled.Destroyed) != 1 {
		t.Fatalf("expected one destroyed relation, got %d", len(cycled.Destroyed))
	}
	if got := cycled.Destroyed[0].RowsChurned; got != 100 {
		t.Errorf("churn is %d, want 100: every deleted row was inserted by this window", got)
	}
	// And it is NOT refill: nothing that left came back.
	if cycled.RefillRatio != 0 {
		t.Errorf("refill ratio is %v; nothing that was deleted returned", cycled.RefillRatio)
	}

	// The mirror: delete 100 rows that pre-existed, then insert 100 different
	// ones. Ordinary traffic beside a deletion, which is the shape #65 was
	// defeated by.
	attacked := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpDelete, 100)...),
		tx(from(evidence.OpInsert, 500000, 100)...),
	}, map[string]int{"public.orders": 1000})

	if got := attacked.Destroyed[0].RowsChurned; got != 0 {
		t.Errorf("churn is %d, want 0: this window destroyed rows it did not create", got)
	}
}

// TestChurnRequiresTheInsertToComeFirst. "Created and then removed" is a claim
// about order. A window that deletes a row and later inserts one with the same
// key has RELOADED it, which is refill; reading that as churn would let a
// reload be counted twice and, worse, let a deletion be discounted by an insert
// that had not happened yet.
func TestChurnRequiresTheInsertToComeFirst(t *testing.T) {
	reloaded := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpDelete, 50)...),
		tx(n(evidence.OpInsert, 50)...),
	}, map[string]int{"public.orders": 1000})

	if got := reloaded.Destroyed[0].RowsChurned; got != 0 {
		t.Errorf("churn is %d, want 0: the inserts came after the deletions, which is a reload", got)
	}
	if reloaded.RefillRatio != 1 {
		t.Errorf("refill ratio is %v, want 1: the same rows came back", reloaded.RefillRatio)
	}
}

// AN UPDATE DOES NOT CREATE A ROW, so a delete that follows one is not churn.
//
// Churn discounts destruction of rows the window created. If an update counted
// as creation, update-then-delete — an ordinary application touching a row and
// a purge removing it later — would excuse destruction of data that pre-existed
// the window entirely. Nothing distinguished the two until this test.
func TestAnUpdateIsNotCreation(t *testing.T) {
	updated := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpUpdate, 40)...),
		tx(n(evidence.OpDelete, 40)...),
	}, map[string]int{"public.orders": 100})

	if len(updated.Destroyed) != 1 {
		t.Fatalf("expected one destroyed relation, got %d", len(updated.Destroyed))
	}
	if got := updated.Destroyed[0].RowsChurned; got != 0 {
		t.Errorf("churn is %d, want 0: these rows were updated, not created, so their "+
			"deletion destroys data that pre-existed the window", got)
	}

	// The control: the same shape with an INSERT is churn, so the assertion
	// above is about updates rather than about order.
	inserted := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpInsert, 40)...),
		tx(n(evidence.OpDelete, 40)...),
	}, map[string]int{"public.orders": 100})
	if got := inserted.Destroyed[0].RowsChurned; got != 40 {
		t.Errorf("churn is %d, want 40 for insert-then-delete", got)
	}
}

// A relation seen BOTH ways in one window is not numerically keyed.
//
// Replica identity can change under a running stream (ALTER TABLE ... REPLICA
// IDENTITY FULL), so one relation can arrive keyed and then unkeyed. Key shape
// computed over the keyed half would describe a key space the relation no
// longer has. `KeysNumeric` excludes any relation seen unkeyed at all, and
// nothing exercised that until now.
func TestARelationSeenUnkeyedIsNeverNumeric(t *testing.T) {
	keyed := op(evidence.OpDelete, 5)
	unkeyed := op(evidence.OpDelete, 6)
	unkeyed.KeyIsWholeRow = true

	s := features.Compute([]evidence.Envelope{tx(keyed, unkeyed)},
		map[string]int{"public.orders": 100})

	d := s.Destroyed[0]
	if d.KeysNumeric {
		t.Error("a relation seen with no key at all was reported as numerically keyed; " +
			"key shape would describe a key space it no longer has")
	}
	if !d.KeysUnkeyed {
		t.Error("the unkeyed half was not reported")
	}
}

// A ROW THAT LEFT AGAIN IS NOT REFILLED.
//
// refilledKeys recorded that an identity came back and never recorded that it
// left, so this sequence read as a complete reload and suppressed the finding
// while the row was, in fact, gone. It is an evasion an attacker can perform in
// the open: delete, put the rows back, delete them again, and the window
// explains itself. Suppression has to be revocable by the same kind of evidence
// that granted it.
func TestARowThatLeftAgainIsNotRefilled(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(op(evidence.OpDelete, 1), op(evidence.OpInsert, 1), op(evidence.OpDelete, 1)),
	}, nil)

	if len(f.UnrefilledRelations) == 0 {
		t.Error("the row is gone, but the relation counts as fully repopulated")
	}
	for _, d := range f.Destroyed {
		if d.Refilled {
			t.Errorf("%s is marked refilled after its rows were deleted again", d.Relation)
		}
	}
}

// The suppressor must still suppress. A reload that leaves the rows in place is
// the benign pattern this whole mechanism exists to recognise, and revoking a
// refill on a later delete must not cost us that.
func TestAGenuineReloadIsStillARefill(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(n(evidence.OpDelete, 100)...),
		tx(n(evidence.OpInsert, 100)...),
	}, nil)

	if len(f.UnrefilledRelations) != 0 {
		t.Errorf("a reload that put every row back is reported as unrefilled: %v", f.UnrefilledRelations)
	}
}

// CHURN IS PER REMOVAL, NOT PER IDENTITY.
//
// As a set, a row created and destroyed twice counted once. Churn is subtracted
// to get the stored data removed, so under-counting it OVER-states destruction:
// the opposite direction from the refill defect above, and a false-positive
// source rather than a false-negative one.
func TestChurnCountsEachRemovalNotEachIdentity(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(op(evidence.OpInsert, 1), op(evidence.OpDelete, 1),
			op(evidence.OpInsert, 1), op(evidence.OpDelete, 1)),
	}, nil)

	for _, d := range f.Destroyed {
		if d.RowsDeleted != 2 {
			t.Errorf("%s: deleted %d, expected 2", d.Relation, d.RowsDeleted)
		}
		if d.RowsChurned != 2 {
			t.Errorf("%s: churn is %d, expected 2 -- the same row was created and destroyed twice",
				d.Relation, d.RowsChurned)
		}
	}
}

// A row must be created AGAIN before its destruction can count as churn again.
// Otherwise "was ever inserted" would let one insert excuse every later delete.
func TestChurnNeedsAFreshInsertEachTime(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(op(evidence.OpInsert, 1), op(evidence.OpDelete, 1)),
		tx(op(evidence.OpDelete, 2)),
	}, nil)

	for _, d := range f.Destroyed {
		if d.RowsChurned != 1 {
			t.Errorf("%s: churn is %d, expected 1 -- only one deleted row was created in this window",
				d.Relation, d.RowsChurned)
		}
	}
}

// A ROW CAN ONLY BE REMOVED ONCE PER CREATION.
//
// Churn is subtracted from the deletes to get stored data removed, so counting
// a removal twice understates destruction -- and "was ever inserted" would let
// one insert excuse an unbounded number of later deletes of that identity. The
// stream should never emit a second delete without an intervening insert; this
// is what stops a decoder that does from buying suppression with it.
//
// Written because the mutation that drops the removal survived the two churn
// tests above: both re-insert between deletes, so both count 2 either way.
func TestASecondDeleteWithoutAFreshInsertIsNotChurnAgain(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(op(evidence.OpInsert, 1), op(evidence.OpDelete, 1), op(evidence.OpDelete, 1)),
	}, nil)

	for _, d := range f.Destroyed {
		if d.RowsChurned != 1 {
			t.Errorf("%s: churn is %d, expected 1 -- one row was created, so at most one removal of it "+
				"can be churn however many deletes arrive", d.Relation, d.RowsChurned)
		}
	}
}

// TRUNCATE -> INSERT -> TRUNCATE LEAVES AN EMPTY TABLE.
//
// The same defect as the keyed one above, on the path that does not use keys:
// insertedAfterDestruction was a running count that no later destruction
// reset, so the remembered insert outlived the row it described and the window
// explained itself while the table was empty.
func TestATruncateRevokesTheRefillItRemoved(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(truncate(), op(evidence.OpInsert, 1), truncate()),
	}, nil)

	if f.RefillAfterTruncate {
		t.Error("the table is empty, but the window reports a refill after truncate")
	}
	if len(f.UnrefilledRelations) == 0 {
		t.Error("the table is empty, but no relation is reported as unrefilled")
	}
}

// The suppressor must still suppress: a truncate followed by a reload that
// leaves rows in place is the benign pattern, and revoking on destruction must
// not cost us it.
func TestATruncateFollowedByAReloadIsStillARefill(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(truncate()),
		tx(n(evidence.OpInsert, 100)...),
	}, nil)

	if !f.RefillAfterTruncate {
		t.Error("a truncate followed by a reload is not reported as refilled")
	}
}

// A row inserted after a truncate and then deleted is not standing evidence of
// a reload. Without this, the revocation above could be stepped around with one
// keyed insert and a delete instead of a second truncate.
func TestARowInsertedAfterTruncateAndThenDeletedIsNotRefill(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(truncate(), op(evidence.OpInsert, 1), op(evidence.OpDelete, 1)),
	}, nil)

	if f.RefillAfterTruncate {
		t.Error("the only row put back was removed again, but the window reports a refill")
	}
}

// Each relation's final state is its own. A window that truncates two tables
// and reloads one must not let the reloaded one explain the empty one.
func TestOneReloadedRelationDoesNotExplainAnotherLeftEmpty(t *testing.T) {
	kept, emptied := "public.kept", "public.emptied"
	f := features.Compute([]evidence.Envelope{
		{Changes: []evidence.Change{
			{Seq: 0, Schema: "public", Table: "kept", Operation: evidence.OpTruncate},
			{Seq: 1, Schema: "public", Table: "emptied", Operation: evidence.OpTruncate},
			{Seq: 2, Schema: "public", Table: "kept", Operation: evidence.OpInsert,
				Key: key("id", "1"), New: key("id", "1")},
		}},
	}, nil)

	if f.RefillAfterTruncate {
		t.Errorf("one reloaded relation reports the whole window refilled; %s is still empty", emptied)
	}
	var sawEmptied bool
	for _, rel := range f.UnrefilledRelations {
		if rel == emptied {
			sawEmptied = true
		}
		if rel == kept {
			t.Errorf("%s was reloaded but is reported unrefilled", kept)
		}
	}
	if !sawEmptied {
		t.Errorf("%s was truncated and never reloaded, but is not reported unrefilled: %v",
			emptied, f.UnrefilledRelations)
	}
}

func truncate() evidence.Change {
	return evidence.Change{Operation: evidence.OpTruncate}
}

// A truncate revokes KEYED refill evidence too, not only the count.
//
// Deleting rows, putting them back, then truncating leaves the table empty
// while refilledKeys still says every deleted row returned. Nothing downstream
// changes its verdict on that alone -- the truncate branch already reports the
// relation unrefilled -- but RefillRatio is a number a person reads, and
// reporting "everything that left came back" about an empty table is a false
// statement in the evidence.
//
// Written because the mutation that removes only that revocation survived every
// other test here.
func TestATruncateRevokesKeyedRefillEvidence(t *testing.T) {
	f := features.Compute([]evidence.Envelope{
		tx(op(evidence.OpDelete, 1), op(evidence.OpInsert, 1), truncate()),
	}, nil)

	if f.RefillRatio != 0 {
		t.Errorf("refill ratio is %v after a truncate emptied the table; the rows that "+
			"came back were removed again", f.RefillRatio)
	}
}
