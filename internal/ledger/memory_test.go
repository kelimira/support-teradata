package ledger_test

import (
	"context"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"

	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/ledger/ledgertest"
)

// The in-memory ledger is the reference implementation. Every other one runs
// this same suite, which is what makes shipping this one first a sequencing
// decision rather than a shortcut.
func TestMemoryConformance(t *testing.T) {
	ledgertest.RunConformance(t, func() ledger.Ledger {
		return ledger.NewMemory()
	})
}

// A caller keeps a reference to the maps it passed in. If the ledger stored the
// struct rather than its canonical bytes, mutating that map afterwards would
// silently rewrite stored evidence — and evidence that can change after the
// fact is not evidence.
func TestStoredEvidenceIsNotAliasedToTheCaller(t *testing.T) {
	l := ledger.NewMemory()

	ts, err := evidence.NewTimestampFromLayout("2026-08-19T14:32:07.412000Z")
	if err != nil {
		t.Fatal(err)
	}
	original := "199.00"
	keyID := "1"
	values := map[string]*string{"amount": &original}

	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion,
		SourceID:      "prod-postgres-01",
		SourceType:    evidence.SourcePostgreSQL,
		Lineage:       "1",
		Begin:         evidence.Position{Raw: "0/0", Ordinal: 0xFF},
		Commit:        evidence.Position{Raw: "0/1", Ordinal: 0x100},
		CommitTime:    ts,
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": &keyID},
			Old: values,
		}},
	}

	if _, err := l.Accept(context.Background(), e); err != nil {
		t.Fatal(err)
	}

	// The caller mutates what it still holds, and adds a key for good measure.
	tampered := "0.00"
	values["amount"] = &tampered
	values["injected"] = &tampered

	got, ok, err := l.Get(context.Background(), e.LogicalID())
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("evidence is not retrievable")
	}
	stored := got.Changes[0].Old
	if stored["amount"] == nil || *stored["amount"] != "199.00" {
		t.Errorf("stored evidence changed after the caller mutated its map: amount is %v", stored["amount"])
	}
	if _, present := stored["injected"]; present {
		t.Error("a key added by the caller after acceptance appeared in stored evidence")
	}
}
