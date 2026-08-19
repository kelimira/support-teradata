package evidence

import (
	"bytes"
	"testing"
)

// The defect this guards against is silent and slow: PostgreSQL transaction ids
// are 32-bit and wrap, so on a long-lived source the same value recurs. A
// ledger keyed on (source, xid) would eventually treat an unrelated future
// transaction as a duplicate of an old one and drop its evidence — loss that
// looks exactly like correct deduplication.
func TestTransactionRefReuseDoesNotCollide(t *testing.T) {
	before := base(0x1000, "2026-01-01T00:00:00.000000Z")
	before.TransactionRef = "8471"

	afterWraparound := base(0x9000000, "2027-06-01T00:00:00.000000Z")
	afterWraparound.TransactionRef = "8471" // the same xid, years later

	if before.TransactionRef != afterWraparound.TransactionRef {
		t.Fatal("test setup is wrong: both envelopes must share a transaction ref")
	}
	if before.LogicalID() == afterWraparound.LogicalID() {
		t.Fatalf("identity collided on a reused transaction ref: %s", before.LogicalID())
	}
}

// A failover can revisit positions the previous history already issued, so
// lineage is part of identity rather than metadata beside it.
func TestLineageSeparatesIdenticalPositions(t *testing.T) {
	a := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
	b := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
	b.Lineage = "2"

	if a.LogicalID() == b.LogicalID() {
		t.Fatalf("identity ignored lineage: both are %s", a.LogicalID())
	}
}

func TestLogicalIDSurvivesSerialization(t *testing.T) {
	for name, envelopes := range scenarios() {
		t.Run(name, func(t *testing.T) {
			for _, original := range envelopes {
				encoded, err := Marshal(original)
				if err != nil {
					t.Fatal(err)
				}
				decoded, err := Unmarshal(encoded)
				if err != nil {
					t.Fatal(err)
				}
				if got, want := decoded.LogicalID(), original.LogicalID(); got != want {
					t.Errorf("logical id changed across serialization: %s -> %s", want, got)
				}
				if got, want := decoded.ChangeID(0), original.ChangeID(0); got != want {
					t.Errorf("change id changed across serialization: %s -> %s", want, got)
				}
			}
		})
	}
}

// Physical redelivery is expected. Duplicate logical evidence is not.
func TestDuplicateDeliveryYieldsOneIdentity(t *testing.T) {
	envelopes := scenarios()["duplicate_delivery"]
	if len(envelopes) != 2 {
		t.Fatalf("fixture should deliver the same transaction twice, got %d", len(envelopes))
	}

	seen := map[string]int{}
	for _, e := range envelopes {
		seen[e.LogicalID()]++
	}
	if len(seen) != 1 {
		t.Fatalf("expected one logical identity across redelivery, got %d: %v", len(seen), seen)
	}
	for id, n := range seen {
		if n != 2 {
			t.Errorf("expected %s delivered twice, saw %d", id, n)
		}
	}
}

// Sequence numbers are identity, so two changes in one transaction must never
// resolve to the same change id.
func TestChangeIDsAreDistinctWithinATransaction(t *testing.T) {
	e := scenarios()["multi_table"][0]
	seen := map[string]bool{}
	for i := range e.Changes {
		id := e.ChangeID(i)
		if seen[id] {
			t.Fatalf("duplicate change id %s", id)
		}
		seen[id] = true
	}
	if len(seen) != len(e.Changes) {
		t.Fatalf("expected %d distinct change ids, got %d", len(e.Changes), len(seen))
	}
}

// Commit time is the ordering authority, so its rendering must be exact and
// fixed-width. RFC3339Nano would trim trailing zeros and make the same instant
// serialize two different ways.
func TestCommitTimeRenderingIsFixedWidth(t *testing.T) {
	e := base(0x100, "2026-08-19T14:32:07.400000Z")
	encoded, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(encoded, []byte(`"commit_time":"2026-08-19T14:32:07.400000Z"`)) {
		t.Errorf("commit time lost its fixed-width rendering: %s", encoded)
	}
}
