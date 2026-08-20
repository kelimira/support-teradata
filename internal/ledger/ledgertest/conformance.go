// Package ledgertest is the conformance suite every Ledger implementation must
// pass.
//
// It exists so that the decision to ship an in-memory ledger first is safe
// rather than a shortcut: a persistent implementation added later is judged
// against exactly the properties the first one established, and the two cannot
// quietly diverge. If this suite is thin, that decision was wrong.
//
// It is a separate package so that the production build does not link testing.
package ledgertest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
)

// New builds a fresh, empty Ledger. Each conformance case gets its own.
type New func() ledger.Ledger

// RunConformance exercises every property a Ledger must have.
func RunConformance(t *testing.T, newLedger New) {
	t.Helper()

	cases := []struct {
		name string
		run  func(*testing.T, ledger.Ledger)
	}{
		{"accepts evidence", acceptsEvidence},
		{"redelivery yields one record", redeliveryYieldsOneRecord},
		{"rejects invalid evidence and stores nothing", rejectsInvalidEvidence},
		{"reused transaction ref does not collide", reusedTransactionRefDoesNotCollide},
		{"lineage separates identical positions", lineageSeparatesIdenticalPositions},
		{"retrieved evidence is byte identical", retrievedEvidenceIsByteIdentical},
		{"since returns commit order", sinceReturnsCommitOrder},
		{"since bound is exclusive", sinceBoundIsExclusive},
		{"since respects limit", sinceRespectsLimit},
		{"since is scoped to one lineage", sinceIsScopedToOneLineage},
		{"empty ledger has no accepted position", emptyLedgerHasNoAcceptedPosition},
		{"absent position is the zero value", absentPositionIsZero},
		{"accepted tracks the highest position", acceptedTracksHighestPosition},
		{"accepted never exceeds what was accepted", acceptedNeverExceedsWhatWasAccepted},
		{"concurrent redelivery yields one record", concurrentRedeliveryYieldsOneRecord},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, newLedger())
		})
	}
}

// --- builders -------------------------------------------------------------

func ptr(s string) *string { return &s }

// envelopeAt builds a valid envelope at a commit ordinal.
func envelopeAt(ordinal uint64) evidence.Envelope {
	ts, err := evidence.NewTimestampFromLayout("2026-08-19T14:32:07.412000Z")
	if err != nil {
		panic(err)
	}
	return evidence.Envelope{
		SchemaVersion:  evidence.SchemaVersion,
		SourceID:       "prod-postgres-01",
		SourceType:     evidence.SourcePostgreSQL,
		Lineage:        "1",
		TransactionRef: "8471",
		Begin:          evidence.Position{Raw: "0/0", Ordinal: ordinal - 1},
		Commit:         evidence.Position{Raw: "0/1", Ordinal: ordinal},
		CommitTime:     evidence.NewTimestamp(ts.Time().Add(time.Duration(ordinal) * time.Millisecond)),
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": ptr("1")},
		}},
	}
}

func accept(t *testing.T, l ledger.Ledger, e evidence.Envelope) bool {
	t.Helper()
	ok, err := l.Accept(context.Background(), e)
	if err != nil {
		t.Fatalf("accept %s: %v", e.LogicalID(), err)
	}
	return ok
}

// --- cases ----------------------------------------------------------------

func acceptsEvidence(t *testing.T, l ledger.Ledger) {
	e := envelopeAt(0x100)
	if !accept(t, l, e) {
		t.Fatal("first acceptance should report the record as new")
	}

	got, ok, err := l.Get(context.Background(), e.LogicalID())
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("accepted evidence %s is not retrievable", e.LogicalID())
	}
	if got.LogicalID() != e.LogicalID() {
		t.Errorf("retrieved %s, accepted %s", got.LogicalID(), e.LogicalID())
	}
}

// Physical redelivery is expected and is not an error. The caller learns it was
// a duplicate from the returned bool, never from an error it has to classify.
func redeliveryYieldsOneRecord(t *testing.T, l ledger.Ledger) {
	e := envelopeAt(0x100)

	if !accept(t, l, e) {
		t.Fatal("first acceptance should report new")
	}
	if accept(t, l, e) {
		t.Fatal("redelivery reported the record as new; the ledger is not idempotent")
	}
	if accept(t, l, e) {
		t.Fatal("third delivery reported the record as new")
	}

	all, err := l.Since(context.Background(), e.SourceID, e.Lineage, evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 {
		t.Fatalf("three deliveries produced %d records, expected 1", len(all))
	}
}

// A ledger stores evidence; it does not repair it. And a rejection must leave
// nothing behind, or a later read returns a transaction that was never accepted.
func rejectsInvalidEvidence(t *testing.T, l ledger.Ledger) {
	bad := envelopeAt(0x100)
	bad.Lineage = "" // identity depends on it

	ok, err := l.Accept(context.Background(), bad)
	if err == nil {
		t.Fatal("expected invalid evidence to be rejected")
	}
	if !errors.Is(err, ledger.ErrInvalidEvidence) {
		t.Errorf("error should wrap ErrInvalidEvidence, got %v", err)
	}
	if ok {
		t.Error("a rejected envelope must not report as accepted")
	}

	all, err := l.Since(context.Background(), bad.SourceID, bad.Lineage, evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 0 {
		t.Errorf("a rejected envelope left %d records behind", len(all))
	}
	if _, found, _ := l.Accepted(context.Background(), bad.SourceID, bad.Lineage); found {
		t.Error("a rejected envelope advanced the accepted position")
	}
}

// PostgreSQL transaction ids are 32-bit and wrap. The same ref recurring years
// later must not be mistaken for redelivery — that is silent evidence loss
// wearing the costume of correct deduplication.
func reusedTransactionRefDoesNotCollide(t *testing.T, l ledger.Ledger) {
	before := envelopeAt(0x1000)
	before.TransactionRef = "8471"

	afterWraparound := envelopeAt(0x9000000)
	afterWraparound.TransactionRef = "8471"

	if !accept(t, l, before) {
		t.Fatal("first transaction should be new")
	}
	if !accept(t, l, afterWraparound) {
		t.Fatal("a reused transaction ref was mistaken for redelivery; evidence was dropped")
	}

	all, err := l.Since(context.Background(), before.SourceID, before.Lineage, evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 {
		t.Fatalf("expected 2 records, got %d", len(all))
	}
}

// A failover can revisit positions the previous history already issued.
func lineageSeparatesIdenticalPositions(t *testing.T, l ledger.Ledger) {
	a := envelopeAt(0x100)
	b := envelopeAt(0x100)
	b.Lineage = "2"

	if !accept(t, l, a) {
		t.Fatal("first lineage should be new")
	}
	if !accept(t, l, b) {
		t.Fatal("the same position in a different lineage was treated as redelivery")
	}

	for _, e := range []evidence.Envelope{a, b} {
		got, err := l.Since(context.Background(), e.SourceID, e.Lineage, evidence.Position{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 {
			t.Errorf("lineage %s holds %d records, expected 1", e.Lineage, len(got))
		}
	}
}

// Evidence is only evidence if it comes back unchanged.
func retrievedEvidenceIsByteIdentical(t *testing.T, l ledger.Ledger) {
	e := envelopeAt(0x100)
	want, err := evidence.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	accept(t, l, e)

	got, ok, err := l.Get(context.Background(), e.LogicalID())
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("accepted evidence is not retrievable")
	}
	gotBytes, err := evidence.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBytes) != string(want) {
		t.Errorf("retrieved evidence differs from what was accepted\naccepted:  %s\nretrieved: %s", want, gotBytes)
	}
}

// Ordering is the contract, not an artifact of insertion. The recovery boundary
// and every rolling window depend on it.
func sinceReturnsCommitOrder(t *testing.T, l ledger.Ledger) {
	for _, ordinal := range []uint64{0x300, 0x100, 0x400, 0x200} {
		accept(t, l, envelopeAt(ordinal))
	}

	got, err := l.Since(context.Background(), "prod-postgres-01", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []uint64{0x100, 0x200, 0x300, 0x400}
	if len(got) != len(want) {
		t.Fatalf("returned %d records, expected %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Commit.Ordinal != want[i] {
			t.Errorf("position %d: got %x, want %x (insertion order was returned, not commit order)",
				i, got[i].Commit.Ordinal, want[i])
		}
	}
}

func sinceBoundIsExclusive(t *testing.T, l ledger.Ledger) {
	for _, ordinal := range []uint64{0x100, 0x200, 0x300} {
		accept(t, l, envelopeAt(ordinal))
	}

	got, err := l.Since(context.Background(), "prod-postgres-01", "1", evidence.Position{Ordinal: 0x200}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("returned %d records, expected 1 strictly after 0x200", len(got))
	}
	if got[0].Commit.Ordinal != 0x300 {
		t.Errorf("returned %x; the lower bound must be exclusive", got[0].Commit.Ordinal)
	}
}

func sinceRespectsLimit(t *testing.T, l ledger.Ledger) {
	for i := uint64(1); i <= 10; i++ {
		accept(t, l, envelopeAt(i*0x100))
	}

	got, err := l.Since(context.Background(), "prod-postgres-01", "1", evidence.Position{}, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("returned %d records, expected 3", len(got))
	}
	// A limit must take the earliest, not an arbitrary subset: a caller
	// paginating forward would otherwise skip evidence.
	if got[0].Commit.Ordinal != 0x100 {
		t.Errorf("limit returned from %x; it must start at the earliest match", got[0].Commit.Ordinal)
	}
}

func sinceIsScopedToOneLineage(t *testing.T, l ledger.Ledger) {
	a := envelopeAt(0x100)
	b := envelopeAt(0x200)
	b.Lineage = "2"
	accept(t, l, a)
	accept(t, l, b)

	got, err := l.Since(context.Background(), "prod-postgres-01", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("lineage 1 returned %d records; lineages must not bleed into each other", len(got))
	}
}

// An empty ledger must not answer "position zero". A caller would read that as
// "acknowledged up to zero" and advance a source past evidence it never stored.
func emptyLedgerHasNoAcceptedPosition(t *testing.T, l ledger.Ledger) {
	pos, found, err := l.Accepted(context.Background(), "prod-postgres-01", "1")
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Errorf("an empty ledger reported an accepted position: %+v", pos)
	}
}

// Callers read the position alongside the found flag, and a defensive caller
// that zeroes it when found is false would otherwise be guarding an assumption
// no implementation is obliged to honour. Making it a contract is what lets that
// guard mean something.
func absentPositionIsZero(t *testing.T, l ledger.Ledger) {
	pos, found, err := l.Accepted(context.Background(), "prod-postgres-01", "1")
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatal("expected nothing to be accepted")
	}
	if pos != (evidence.Position{}) {
		t.Errorf("position is %+v when nothing was accepted; it must be the zero value so a caller reading it cannot acknowledge evidence that does not exist", pos)
	}
}

func acceptedTracksHighestPosition(t *testing.T, l ledger.Ledger) {
	for _, ordinal := range []uint64{0x100, 0x300, 0x200} {
		accept(t, l, envelopeAt(ordinal))
	}

	pos, found, err := l.Accepted(context.Background(), "prod-postgres-01", "1")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("expected an accepted position")
	}
	if pos.Ordinal != 0x300 {
		t.Errorf("accepted position is %x, expected the highest accepted, 0x300", pos.Ordinal)
	}
}

// The invariant this protects: a source may acknowledge up to the accepted
// position and never past it. The prototype advanced on receipt instead, so a
// crash left a silent gap.
func acceptedNeverExceedsWhatWasAccepted(t *testing.T, l ledger.Ledger) {
	accept(t, l, envelopeAt(0x100))

	rejected := envelopeAt(0x900)
	rejected.SourceType = "" // invalid
	if _, err := l.Accept(context.Background(), rejected); err == nil {
		t.Fatal("expected the envelope to be rejected")
	}

	pos, found, err := l.Accepted(context.Background(), "prod-postgres-01", "1")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("expected an accepted position")
	}
	if pos.Ordinal != 0x100 {
		t.Errorf("accepted position advanced to %x on a rejected envelope; a source acknowledging that would skip evidence", pos.Ordinal)
	}
}

// Single-writer-per-source is a pipeline constraint, but the ledger is shared
// across sources, so it must be safe under concurrent use by construction.
func concurrentRedeliveryYieldsOneRecord(t *testing.T, l ledger.Ledger) {
	e := envelopeAt(0x100)

	const goroutines = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	newCount := 0

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			isNew, err := l.Accept(context.Background(), e)
			if err != nil {
				t.Errorf("concurrent accept: %v", err)
				return
			}
			if isNew {
				mu.Lock()
				newCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if newCount != 1 {
		t.Errorf("%d goroutines reported the record as new; exactly one must", newCount)
	}

	all, err := l.Since(context.Background(), e.SourceID, e.Lineage, evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 {
		t.Errorf("concurrent redelivery produced %d records, expected 1", len(all))
	}
}
