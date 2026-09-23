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

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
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
		{"everything accepted comes back", everythingAcceptedComesBack},
		{"since returns evidence unaltered", sinceReturnsEvidenceUnaltered},
		{"accepted is scoped to one lineage", acceptedIsScopedToOneLineage},
		{"stored evidence is not aliased to the caller", storedEvidenceIsNotAliased},
		{"conflicting evidence under one id is refused", conflictingEvidenceIsRefused},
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

// The property the suite was missing, and the one that let a ledger which
// silently evicts pass every case: accept a meaningful number of transactions
// and require every single one back. The previous cases accepted four or ten
// and asserted on three, so a store that kept the first few and dropped the
// rest looked healthy.
func everythingAcceptedComesBack(t *testing.T, l ledger.Ledger) {
	const n = 100

	want := make([]string, 0, n)
	for i := 1; i <= n; i++ {
		e := envelopeAt(uint64(i) * 0x10)
		if !accept(t, l, e) {
			t.Fatalf("envelope %d was not accepted", i)
		}
		want = append(want, e.LogicalID())
	}

	got, err := l.Since(context.Background(), "prod-postgres-01", "1", evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != n {
		t.Fatalf("accepted %d transactions, read back %d; evidence was lost between acceptance and retrieval", n, len(got))
	}
	for i, e := range got {
		if e.LogicalID() != want[i] {
			t.Fatalf("position %d: read %s, accepted %s", i, e.LogicalID(), want[i])
		}
	}
}

// Byte identity was only ever checked through Get, but Since is the path replay
// and every downstream consumer actually use. A ledger that altered evidence on
// the way out through Since alone passed the whole suite.
func sinceReturnsEvidenceUnaltered(t *testing.T, l ledger.Ledger) {
	e := envelopeAt(0x100)
	want, err := evidence.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	accept(t, l, e)

	got, err := l.Since(context.Background(), e.SourceID, e.Lineage, evidence.Position{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("read back %d transactions, expected 1", len(got))
	}
	gotBytes, err := evidence.Marshal(got[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBytes) != string(want) {
		t.Errorf("Since altered evidence on the way out\naccepted:  %s\nretrieved: %s", want, gotBytes)
	}
}

// Since was scoped per lineage but Accepted was only ever queried for one, so a
// ledger that fell back to another lineage's position passed. That is precisely
// the failover case lineage exists to separate: acknowledging a position from
// the history before a promotion would skip everything after it.
func acceptedIsScopedToOneLineage(t *testing.T, l ledger.Ledger) {
	before := envelopeAt(0x900)
	after := envelopeAt(0x100)
	after.Lineage = "2"

	accept(t, l, before)
	accept(t, l, after)

	pos, found, err := l.Accepted(context.Background(), "prod-postgres-01", "2")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("expected lineage 2 to report a position")
	}
	if pos.Ordinal != 0x100 {
		t.Errorf("lineage 2 reports %x, which belongs to lineage 1; acknowledging it would skip evidence", pos.Ordinal)
	}

	// A lineage that has accepted nothing must not borrow another's position.
	if _, found, err := l.Accepted(context.Background(), "prod-postgres-01", "3"); err != nil {
		t.Fatal(err)
	} else if found {
		t.Error("an untouched lineage reported a position")
	}
}

// The anti-aliasing property was tested only for the in-memory implementation,
// so the stated reason for storing canonical bytes was never a requirement any
// other implementation had to meet.
func storedEvidenceIsNotAliased(t *testing.T, l ledger.Ledger) {
	original := "199.00"
	values := map[string]*string{"id": ptr("1"), "amount": &original}

	e := envelopeAt(0x100)
	e.Changes[0].Old = values
	accept(t, l, e)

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
		t.Errorf("stored evidence changed after the caller mutated its map: %v", stored["amount"])
	}
	if _, present := stored["injected"]; present {
		t.Error("a key the caller added after acceptance appeared in stored evidence")
	}
}

// Deduplication and conflict were indistinguishable: two envelopes sharing an
// identity but carrying different evidence produced a silent "already present".
// Invariant 3 calls duplicate logical evidence a defect, so it needs a detector
// rather than a shrug.
func conflictingEvidenceIsRefused(t *testing.T, l ledger.Ledger) {
	first := envelopeAt(0x100)
	conflicting := envelopeAt(0x100)
	conflicting.Changes[0].Table = "customers" // same identity, different evidence

	if !accept(t, l, first) {
		t.Fatal("the first transaction should be new")
	}

	isNew, err := l.Accept(context.Background(), conflicting)
	if err == nil {
		t.Error("conflicting evidence under one logical id was accepted silently; a real conflict is indistinguishable from redelivery")
	}
	if isNew {
		t.Error("conflicting evidence reported itself as newly accepted")
	}

	// The original must survive: a conflict is refused, not applied.
	got, ok, err := l.Get(context.Background(), first.LogicalID())
	if err != nil || !ok {
		t.Fatalf("the original evidence is gone: %v", err)
	}
	if got.Changes[0].Table != "orders" {
		t.Errorf("the conflicting write overwrote the original: table is %q", got.Changes[0].Table)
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

// This case asserts the documented behaviour on deliberately out-of-order
// input, which locks in a precondition worth naming: Accepted reports the
// HIGHEST position, and that is safe to acknowledge only because a Source
// delivers in commit order. A ledger cannot detect a gap on its own, because it
// does not know what it was never sent (see docs/design/evidence.md 6.2).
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
