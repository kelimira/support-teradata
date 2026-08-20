package features_test

import (
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
)

func tx(ops ...evidence.Change) evidence.Envelope {
	for i := range ops {
		ops[i].Seq = i
		ops[i].Schema, ops[i].Table = "public", "orders"
	}
	return evidence.Envelope{Changes: ops}
}

func op(o evidence.Operation) evidence.Change { return evidence.Change{Operation: o} }

func n(o evidence.Operation, count int) []evidence.Change {
	out := make([]evidence.Change, count)
	for i := range out {
		out[i] = op(o)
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
		rel("public", "scratch", n(evidence.OpInsert, 2)),  // ratio 2.0
		rel("public", "orders", n(evidence.OpDelete, 500)), // ratio 0.0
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
