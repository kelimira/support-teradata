package pgoutput_test

import (
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/minimize"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

// applyCapture runs the committed capture through a stream.
func applyCapture(t *testing.T) []evidence.Envelope {
	t.Helper()
	s := pgoutput.NewStream("qw", "1")
	var out []evidence.Envelope
	for i, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		env, err := s.Apply(v)
		if err != nil {
			t.Fatalf("message %d (%T): %v", i, v, err)
		}
		if env != nil {
			out = append(out, *env)
		}
	}
	return out
}

// Minimising each change as it is decoded yields, byte for byte, the envelope
// that minimising the whole transaction at commit does. The agent relies on
// this to hold a transaction minimised while it is assembled.
func TestAChangeTransformGivesTheEnvelopeMinimisingAtCommitDoes(t *testing.T) {
	m, err := minimize.New([]byte(strings.Repeat("s", 32)), "qw")
	if err != nil {
		t.Fatal(err)
	}
	whole := applyCapture(t)
	s := pgoutput.NewStream("qw", "1")
	s.SetChangeTransform(m.Change)
	var each []evidence.Envelope
	for i, raw := range captured(t) {
		v, err := pgoutput.Decode(raw)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		env, err := s.Apply(v)
		if err != nil {
			t.Fatalf("message %d (%T): %v", i, v, err)
		}
		if env != nil {
			each = append(each, *env)
		}
	}
	if len(each) != len(whole) || len(whole) == 0 {
		t.Fatalf("%d transactions minimised per change, %d whole", len(each), len(whole))
	}
	for i := range whole {
		want, err := evidence.Marshal(m.Envelope(whole[i]))
		if err != nil {
			t.Fatal(err)
		}
		got, err := evidence.Marshal(each[i])
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != string(want) {
			t.Errorf("transaction %d differs:\n per change %s\n at commit  %s", i, got, want)
		}
	}
}

// THE END-TO-END CLAIM. Real bytes in, valid evidence out.
//
// If real traffic produces something the contract rejects, that is a finding
// about the contract rather than about the traffic, and it must surface here
// rather than being filtered away.
func TestCapturedBytesProduceValidEnvelopes(t *testing.T) {
	envs := applyCapture(t)
	if len(envs) == 0 {
		t.Fatal("the capture produced no transactions; this test proved nothing")
	}

	changes := 0
	for i, e := range envs {
		if err := e.Validate(); err != nil {
			t.Errorf("transaction %d does not satisfy the evidence contract: %v", i, err)
		}
		changes += len(e.Changes)
	}
	t.Logf("%d transactions, %d changes, 0 rejected by the contract", len(envs), changes)

	if changes == 0 {
		t.Error("no changes were produced at all; the capture contains inserts, updates, deletes and a truncate")
	}
}

// The key comes from the Relation message's flags, not from a column being named
// "id" — including for a composite key, which the inference could not express.
func TestKeysComeFromTheRelationDefinition(t *testing.T) {
	var composite, single int
	for _, e := range applyCapture(t) {
		for _, c := range e.Changes {
			if c.Operation != evidence.OpDelete {
				continue
			}
			switch {
			case len(c.Key) > 1:
				composite++
				if c.Table != "cart_items" {
					t.Errorf("%s.%s reported a composite key %v", c.Schema, c.Table, keyNames(c.Key))
				}
			case len(c.Key) == 1:
				single++
			default:
				t.Errorf("a delete on %s.%s carries no key at all", c.Schema, c.Table)
			}
		}
	}
	if composite == 0 {
		t.Error("no composite key was produced; qw.cart_items is keyed on (cart_id, sku) and the capture deletes from it")
	}
	t.Logf("deletes with a single-column key: %d, with a composite key: %d", single, composite)
}

// One truncate message naming N relations is N destructive changes. Collapsing
// them would make the count of what was destroyed depend on how the statement
// was written.
func TestATruncateBecomesOneChangePerRelation(t *testing.T) {
	var truncs int
	for _, e := range applyCapture(t) {
		for _, c := range e.Changes {
			if c.Operation == evidence.OpTruncate {
				truncs++
				if c.Table == "" {
					t.Error("a truncate change names no table")
				}
			}
		}
	}
	if truncs == 0 {
		t.Fatal("the capture contains a truncate and none was produced")
	}
}

// A change arriving before its relation definition cannot be named, and an
// unnamed change is a gap rather than evidence. Guessing a table here is how a
// finding ends up describing the wrong one.
func TestAChangeBeforeItsRelationIsRefused(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	if _, err := s.Apply(pgoutput.Begin{XID: 1}); err != nil {
		t.Fatal(err)
	}
	_, err := s.Apply(pgoutput.Insert{RelationOID: 999, New: pgoutput.Tuple{Kind: pgoutput.TupleNew}})
	if err == nil {
		t.Fatal("a change to an unknown relation was accepted; it cannot be named")
	}
	if !strings.Contains(err.Error(), "before its definition") {
		t.Errorf("refused for the wrong reason: %v", err)
	}
}

// Transactions do not nest. A BEGIN inside one would discard everything already
// collected if it silently replaced the open transaction.
func TestANestedBeginIsRefused(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	if _, err := s.Apply(pgoutput.Begin{XID: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(pgoutput.Begin{XID: 2}); err == nil {
		t.Error("a nested BEGIN was accepted, discarding the open transaction")
	}
	if _, err := pgoutput.NewStream("s", "1").Apply(pgoutput.Commit{}); err == nil {
		t.Error("a COMMIT with no open transaction was accepted")
	}
}

// An unchanged TOAST value is a column whose value we DO NOT KNOW. Recording it
// as NULL would claim the database holds no value there, which is a false
// statement about data that is still present.
func TestAnUnchangedToastIsAbsentAndWarned(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{
		OID: 1, Namespace: "public", Name: "docs",
		Columns: []pgoutput.Column{
			{Key: true, Name: "id"},
			{Name: "body"},
		},
	})
	s.Apply(pgoutput.Begin{XID: 7})
	if _, err := s.Apply(pgoutput.Update{RelationOID: 1, New: pgoutput.Tuple{
		Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{
			{Text: "1"},
			{Unchanged: true},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	env, err := s.Apply(pgoutput.Commit{})
	if err != nil {
		t.Fatal(err)
	}

	c := env.Changes[0]
	if _, present := c.New["body"]; present {
		t.Error("an unchanged TOAST column is present in the map; absent means not captured, and that is what it is")
	}
	if v, present := c.New["id"]; !present || v == nil || *v != "1" {
		t.Errorf("the transmitted column is %v, expected 1", c.New["id"])
	}
	var warned bool
	for _, w := range c.Warnings {
		if w.Code == evidence.WarnUnchangedTOAST {
			warned = true
		}
	}
	if !warned {
		t.Error("no unchanged-TOAST warning was recorded, so the gap is invisible")
	}
}

// NULL is a value the database holds. It must be present in the map, as nil.
func TestANullColumnIsPresentAndNil(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "note"}}})
	s.Apply(pgoutput.Begin{XID: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Null: true}}}})
	env, _ := s.Apply(pgoutput.Commit{})

	v, present := env.Changes[0].New["note"]
	if !present {
		t.Fatal("a NULL column is absent from the map; absent means not captured, which is a different fact")
	}
	if v != nil {
		t.Errorf("a NULL column rendered as %q", *v)
	}
}

// A relation redefinition replaces the cached copy rather than merging with it.
// A column dropped from a table must not survive in our copy.
func TestARelationRedefinitionReplacesTheCachedCopy(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "dropped"}}})
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}}})

	s.Apply(pgoutput.Begin{XID: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "1"}}}})
	env, _ := s.Apply(pgoutput.Commit{})

	if _, present := env.Changes[0].New["dropped"]; present {
		t.Error("a column removed from the relation survived in the cache")
	}
	if s.Relations() != 1 {
		t.Errorf("the cache holds %d relations, expected 1 replaced entry", s.Relations())
	}
}

func keyNames(m map[string]*string) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// One truncate naming several relations is several changes. The captured
// fixture truncates a single table, so collapsing to the first is invisible
// there — this is the case that distinguishes them.
func TestATruncateOfSeveralRelationsIsSeveralChanges(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	for _, r := range []struct {
		oid  uint32
		name string
	}{{1, "a"}, {2, "b"}, {3, "c"}} {
		s.Apply(pgoutput.Relation{OID: r.oid, Namespace: "public", Name: r.name,
			Columns: []pgoutput.Column{{Key: true, Name: "id"}}})
	}
	s.Apply(pgoutput.Begin{XID: 1})
	if _, err := s.Apply(pgoutput.Truncate{RelationOIDs: []uint32{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	env, err := s.Apply(pgoutput.Commit{})
	if err != nil {
		t.Fatal(err)
	}

	if len(env.Changes) != 3 {
		t.Fatalf("a truncate of three relations produced %d change(s); the count of what was destroyed must not depend on how the statement was written", len(env.Changes))
	}
	// In the order the message named them. The record is evidence about what the
	// stream said, and reordering it is a change to that evidence — Seq is
	// meaningless if the sequence is arbitrary.
	want := []string{"a", "b", "c"}
	for i, c := range env.Changes {
		if c.Operation != evidence.OpTruncate {
			t.Errorf("change %d is %s, expected TRUNCATE", i, c.Operation)
		}
		if c.Table != want[i] {
			t.Errorf("change %d is %s, expected %s — the truncate order is not preserved", i, c.Table, want[i])
		}
		if c.Seq != i {
			t.Errorf("change %d has Seq %d", i, c.Seq)
		}
	}
}

// A partial key identifies the wrong row, so an incomplete one is no key at all.
// Returning the columns that happened to arrive would produce a key that looks
// usable and points somewhere else.
func TestAnIncompleteKeyIsNoKey(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	// Composite key, but the tuple carries a value for only one of the two.
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "cart",
		Columns: []pgoutput.Column{
			{Key: true, Name: "cart_id"},
			{Key: true, Name: "sku"},
		}})
	s.Apply(pgoutput.Begin{XID: 1})
	s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind: pgoutput.TupleKey,
		Values: []pgoutput.ColumnValue{
			{Text: "7"},
			{Unchanged: true}, // not captured
		},
	}})
	env, _ := s.Apply(pgoutput.Commit{})

	if k := env.Changes[0].Key; len(k) != 0 {
		t.Errorf("an incomplete composite key was reported as %v; a partial key points at the wrong row", keyNames(k))
	}
}

// A key tuple's NULLs are placeholders for columns that were not transmitted,
// not values the row held. Recording them as the old row asserts the row was
// mostly empty.
func TestAKeyTupleIsNotAnOldRow(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "body"}}})
	s.Apply(pgoutput.Begin{XID: 1})
	s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleKey,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Null: true}},
	}})
	env, _ := s.Apply(pgoutput.Commit{})

	c := env.Changes[0]
	if len(c.Old) != 0 {
		t.Errorf("a key tuple was recorded as the old row: %v", c.Old)
	}
	if len(c.Key) != 1 || c.Key["id"] == nil || *c.Key["id"] != "1" {
		t.Errorf("key is %v, expected just id=1", c.Key)
	}

	// Under REPLICA IDENTITY FULL the old row IS evidence and must be kept.
	s2 := pgoutput.NewStream("s", "1")
	s2.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "body"}}})
	s2.Apply(pgoutput.Begin{XID: 1})
	s2.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleOld,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Text: "gone"}},
	}})
	env2, _ := s2.Apply(pgoutput.Commit{})
	if v, ok := env2.Changes[0].Old["body"]; !ok || v == nil || *v != "gone" {
		t.Errorf("a full old row lost its non-key columns: %v", env2.Changes[0].Old)
	}
}

// A relation redefinition REPLACES the cached copy. A merge would let a column
// dropped from a table survive in our copy and be attached to later changes.
func TestARedefinitionDoesNotMergeWithTheOldColumns(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "dropped"}}})
	// Redefined: the second column is now a different one.
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "added"}}})

	s.Apply(pgoutput.Begin{XID: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Text: "v"}}}})
	env, _ := s.Apply(pgoutput.Commit{})

	c := env.Changes[0]
	if _, present := c.New["dropped"]; present {
		t.Error("a column from the superseded definition was attached to a later change")
	}
	if v, present := c.New["added"]; !present || v == nil || *v != "v" {
		t.Errorf("the redefined column is %v, expected v", c.New["added"])
	}
}

// THE POSITIONAL MAPPING BETWEEN A COLUMN AND ITS VALUE.
//
// Nothing bound a column NAME to the value at its index. A mutation that
// prepended tuple values instead of appending them decoded the captured
// composite key TRANSPOSED — cart_id holding "sku-1" and sku holding "0" — and
// the entire repository test suite stayed green. Every published number stayed
// right too: 5 transactions, 10 changes, 0 rejected, 4 composite deletes. The
// measurements that justify this package could not see the error.
//
// The composite key is the shape the design singles out as the thing the text
// plugin "is unable to express at all", and it was the one with no assertion
// binding a name to a value.
func TestColumnValuesLandOnTheirOwnColumns(t *testing.T) {
	for _, e := range applyCapture(t) {
		for _, c := range e.Changes {
			if c.Table != "cart_items" || c.Operation != evidence.OpDelete {
				continue
			}
			cart, okCart := c.Key["cart_id"]
			sku, okSku := c.Key["sku"]
			if !okCart || !okSku || cart == nil || sku == nil {
				t.Fatalf("cart_items delete has key %v, expected both cart_id and sku", c.Key)
			}
			// The fixture's cart_id values are numeric and its sku values all
			// begin "sku-". Transposition swaps them, which is invisible to any
			// assertion that only counts columns.
			if strings.HasPrefix(*cart, "sku-") {
				t.Errorf("cart_id holds %q, which is an sku — the columns are transposed", *cart)
			}
			if !strings.HasPrefix(*sku, "sku-") {
				t.Errorf("sku holds %q, which is not an sku — the columns are transposed", *sku)
			}
		}
	}
}

// The same property stated directly, so it holds for shapes the capture lacks.
func TestEachValueIsNamedByTheColumnAtItsIndex(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "public", Name: "t",
		Columns: []pgoutput.Column{
			{Key: true, Name: "first"},
			{Name: "second"},
			{Name: "third"},
		}})
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "a"}, {Text: "b"}, {Text: "c"}}}})
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	if err != nil {
		t.Fatal(err)
	}

	for name, want := range map[string]string{"first": "a", "second": "b", "third": "c"} {
		got, ok := env.Changes[0].New[name]
		if !ok || got == nil {
			t.Errorf("%s is missing", name)
			continue
		}
		if *got != want {
			t.Errorf("%s holds %q, expected %q — values are not landing on their own columns", name, *got, want)
		}
	}
}

// A tuple NARROWER than the cached relation is the same fact as a wider one —
// we are working from a stale copy — and only the wide case warned.
//
// Constructed: a table cached as (id, email, name) whose live form is
// (email, name) produced key {id: "alice@example.com"} with ZERO warnings,
// passing the evidence contract. The surviving values are attributed to columns
// that did not send them, and the key-extent estimator reads that key.
func TestANarrowTupleReportsDriftLikeAWideOne(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "app", Name: "users",
		Columns: []pgoutput.Column{
			{Key: true, Name: "id"},
			{Name: "email"},
			{Name: "name"},
		}})
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	// The live table has two columns; the redefinition never arrived.
	s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleKey,
		Values: []pgoutput.ColumnValue{{Text: "alice@example.com"}, {Text: "Alice"}},
	}})
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	if err != nil {
		t.Fatal(err)
	}

	c := env.Changes[0]
	var drift bool
	for _, w := range c.Warnings {
		if w.Code == evidence.WarnSchemaDrift {
			drift = true
		}
	}
	if !drift {
		t.Errorf("a tuple narrower than the cached definition produced no drift warning; warnings=%v", c.Warnings)
	}

	// And the wide direction still warns, so the two are symmetric.
	s2 := pgoutput.NewStream("s", "1")
	s2.Apply(pgoutput.Relation{OID: 1, Namespace: "app", Name: "users",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}}})
	s2.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	s2.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Text: "extra"}}}})
	env2, _ := s2.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	var wideDrift bool
	for _, w := range env2.Changes[0].Warnings {
		if w.Code == evidence.WarnSchemaDrift {
			wideDrift = true
		}
	}
	if !wideDrift {
		t.Error("a tuple wider than the cached definition produced no drift warning")
	}
}

// The positional fallback must not be able to collide with a real column name.
// "column_2" is a legal PostgreSQL identifier: a relation carrying one had its
// transmitted value destroyed and replaced by a different column's.
func TestThePositionalFallbackCannotCollideWithARealColumn(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "app", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "column_2"}}})
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "real-id"}, {Text: "real-column_2"}, {Text: "drifted"}}}})
	env, _ := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})

	c := env.Changes[0]
	if len(c.New) != 3 {
		t.Errorf("the map holds %d entries for 3 transmitted values; one was destroyed: %v", len(c.New), c.New)
	}
	if v := c.New["column_2"]; v == nil || *v != "real-column_2" {
		t.Errorf("the real column_2 holds %v, expected real-column_2", c.New["column_2"])
	}
}

// A key column that arrives as SQL NULL identifies nothing: WHERE id IS NULL is
// exactly as useless as no key. It was accepted, and because len(Key) was then 1
// the contract's rule — "a deletion that cannot name its row is not evidence" —
// passed.
func TestANullKeyColumnIsNoKey(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "app", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "body"}}})
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleKey,
		Values: []pgoutput.ColumnValue{{Null: true}, {Null: true}},
	}})
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	if err != nil {
		t.Fatal(err)
	}

	if len(env.Changes[0].Key) != 0 {
		t.Errorf("a NULL key column was accepted as a key: %v", env.Changes[0].Key)
	}
	// The contract must now catch it, which is the point: a deletion that cannot
	// name its row is not evidence.
	if err := env.Validate(); err == nil {
		t.Error("a deletion identifying nothing passed the evidence contract")
	}
}

// A multi-relation TRUNCATE is all-or-nothing. Appending as it went meant a
// truncate of four tables failing on the third left two changes in the open
// transaction, and a later COMMIT shipped that envelope as complete — four
// tables emptied, two recorded, Seq contiguous, passing the contract.
func TestAPartlyUndecodableTruncateRecordsNothing(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	for oid, name := range map[uint32]string{1: "a", 2: "b"} {
		s.Apply(pgoutput.Relation{OID: oid, Namespace: "app", Name: name,
			Columns: []pgoutput.Column{{Key: true, Name: "id"}}})
	}
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})

	// Relation 3 was never defined.
	if _, err := s.Apply(pgoutput.Truncate{RelationOIDs: []uint32{1, 2, 3, 4}}); err == nil {
		t.Fatal("a truncate naming an undefined relation was accepted")
	}

	env, err := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	if len(env.Changes) != 0 {
		t.Errorf("a failed truncate left %d change(s) in the transaction; four tables were emptied and the record would claim %d",
			len(env.Changes), len(env.Changes))
	}
}

// A TRUNCATE naming no relations is not a message this stream can record.
func TestATruncateOfNothingIsRefused(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	if _, err := s.Apply(pgoutput.Truncate{}); err == nil {
		t.Error("a truncate naming zero relations was accepted and would vanish")
	}
}

// Invalid UTF-8 must be rendered as hex with a warning, never left for the
// encoder to replace with U+FFFD — that records a value the database never held.
// No test fed invalid UTF-8 through Stream, so the branch was unpinned.
func TestInvalidUTF8IsRenderedAsHexThroughTheStream(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{OID: 1, Namespace: "app", Name: "t",
		Columns: []pgoutput.Column{{Key: true, Name: "id"}, {Name: "blob"}}})
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	s.Apply(pgoutput.Insert{RelationOID: 1, New: pgoutput.Tuple{Kind: pgoutput.TupleNew,
		Values: []pgoutput.ColumnValue{{Text: "1"}, {Text: "\xff\xfe"}}}})
	env, _ := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})

	c := env.Changes[0]
	v := c.New["blob"]
	if v == nil {
		t.Fatal("the invalid value is absent")
	}
	if !strings.HasPrefix(*v, `\x`) {
		t.Errorf("invalid UTF-8 rendered as %q, expected a hex rendering", *v)
	}
	if strings.ContainsRune(*v, '�') {
		t.Errorf("U+FFFD reached the record: %q", *v)
	}
	var warned bool
	for _, w := range c.Warnings {
		if w.Code == evidence.WarnNonUTF8Value {
			warned = true
		}
	}
	if !warned {
		t.Error("no non-UTF8 warning was recorded")
	}
	if err := env.Validate(); err != nil {
		t.Errorf("the hex rendering does not satisfy the contract: %v", err)
	}
}

// Every change kind must REFUSE a message that arrives with no open
// transaction, and refusing means an error, not a segfault.
//
// Truncate did not. The staging loop reads len(s.open.Changes) at the call site,
// before describe performs its own nil check, so this one path dereferenced nil
// and panicked -- in the package whose whole contract is that it refuses what it
// cannot fully consume.
func TestEveryChangeKindRefusesAMessageOutsideATransaction(t *testing.T) {
	for name, msg := range map[string]any{
		"insert":   pgoutput.Insert{RelationOID: 1},
		"update":   pgoutput.Update{RelationOID: 1},
		"delete":   pgoutput.Delete{RelationOID: 1},
		"truncate": pgoutput.Truncate{RelationOIDs: []uint32{1, 2}},
	} {
		t.Run(name, func(t *testing.T) {
			s := pgoutput.NewStream("src", "1")
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panicked instead of refusing: %v", r)
				}
			}()
			if _, err := s.Apply(msg); err == nil {
				t.Errorf("accepted a %s with no open transaction", name)
			}
		})
	}
}

// REPLICA IDENTITY FULL IS NOT A COMPOSITE KEY.
//
// FULL is the standard advice for a table with NO primary key, and PostgreSQL
// then flags every column as identity. A decoder that only counts key columns
// concludes "composite key" for a relation that has no key at all -- two
// different facts, licensing two different conclusions, and features.go says
// outright that the key-shape states must stay distinct.
//
// Reproduced live on a table with no primary key before this existed (#106):
//
//	{"operation":"DELETE","key":{"kind":"k1","payload":"p1"},
//	                      "old":{"kind":"k1","payload":"p1"}}
//
// Read from the protocol's replica-identity byte rather than counted, because a
// table whose primary key genuinely covers every column looks identical from
// the outside and is a different fact.
func TestFullReplicaIdentityIsMarkedAsWholeRowNotComposite(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{
		OID: 1, Namespace: "vfy", Name: "full_id",
		ReplicaIdentity: 'f',
		Columns: []pgoutput.Column{
			{Key: true, Name: "kind"},
			{Key: true, Name: "payload"},
		},
	})
	s.Apply(pgoutput.Begin{XID: 7})
	if _, err := s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleOld,
		Values: []pgoutput.ColumnValue{{Text: "k1"}, {Text: "p1"}},
	}}); err != nil {
		t.Fatal(err)
	}
	env, err := s.Apply(pgoutput.Commit{})
	if err != nil {
		t.Fatal(err)
	}
	if env == nil || len(env.Changes) != 1 {
		t.Fatalf("expected one change, got %v", env)
	}

	c := env.Changes[0]
	if !c.KeyIsWholeRow {
		t.Error("a FULL-identity relation was not marked as identified by its whole row, " +
			"so downstream cannot tell it from a composite key")
	}
	// The key is still carried: the row IS identifiable, and dropping it would
	// fail the evidence contract's rule that a deletion must name its row.
	if len(c.Key) != 2 {
		t.Errorf("key is %v; the whole row is still the identity and must be recorded", c.Key)
	}
}

// The converse, because otherwise the assertion above passes for anything: an
// ordinary relation must NOT be marked as whole-row, or every table in the
// corpus would claim to have no key.
func TestAnOrdinaryRelationIsNotMarkedAsWholeRow(t *testing.T) {
	for _, identity := range []byte{'d', 'i', 'n', 0} {
		s := pgoutput.NewStream("s", "1")
		s.Apply(pgoutput.Relation{
			OID: 1, Namespace: "public", Name: "orders",
			ReplicaIdentity: identity,
			Columns: []pgoutput.Column{
				{Key: true, Name: "id"},
				{Name: "note"},
			},
		})
		s.Apply(pgoutput.Begin{XID: 7})
		if _, err := s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
			Kind:   pgoutput.TupleKey,
			Values: []pgoutput.ColumnValue{{Text: "1"}, {Null: true}},
		}}); err != nil {
			t.Fatal(err)
		}
		env, err := s.Apply(pgoutput.Commit{})
		if err != nil {
			t.Fatal(err)
		}
		if env.Changes[0].KeyIsWholeRow {
			t.Errorf("replica identity %q was read as whole-row", identity)
		}
	}
}

// A NULL COLUMN UNDER FULL IDENTITY IS PART OF THE ROW, NOT A MISSING KEY.
//
// Measured before this was fixed: a DELETE on a FULL relation with one null
// column produced an EMPTY key, evidence.Validate rejected it as "a deletion
// that cannot name its row", and internal/pipeline returns that as a terminal
// error. One null on a keyless table stopped monitoring -- on a row that was
// entirely identifiable, since `WHERE kind = 'k1' AND payload IS NULL` names it
// perfectly well.
//
// FULL is the standard advice for a table with no primary key, and a table
// keyed on nothing is exactly where nullable columns live, so this is the
// ordinary case rather than a corner of one.
func TestANullColumnUnderFullIdentityStillNamesTheRow(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{
		OID: 1, Namespace: "vfy", Name: "full_id",
		ReplicaIdentity: 'f',
		Columns: []pgoutput.Column{
			{Key: true, Name: "kind"},
			{Key: true, Name: "payload"},
		},
	})
	s.Apply(pgoutput.Begin{XID: 7})
	if _, err := s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleOld,
		Values: []pgoutput.ColumnValue{{Text: "k1"}, {Null: true}},
	}}); err != nil {
		t.Fatal(err)
	}
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 32, EndLSN: 32,
		CommitTime: time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	if env == nil || len(env.Changes) != 1 {
		t.Fatalf("expected one change, got %v", env)
	}

	c := env.Changes[0]
	if len(c.Key) != 2 {
		t.Fatalf("key is %v; under FULL identity the whole row is the key, nulls included", c.Key)
	}
	if v, present := c.Key["payload"]; !present {
		t.Error("the null column was dropped from the key")
	} else if v != nil {
		t.Errorf("the null column came back as %q; it is SQL NULL and must stay so", *v)
	}

	// The consequence that matters: the transaction is evidence rather than an
	// error that stops the pipeline.
	if err := env.Validate(); err != nil {
		t.Errorf("the envelope does not validate, so the pipeline would halt on it: %v", err)
	}
}

// The converse, so the change above is about FULL rather than about nulls: a
// null in a DEFAULT-identity key really does identify nothing, because a
// primary key cannot be null and a null there means something is wrong.
func TestANullKeyUnderDefaultIdentityIsStillRefused(t *testing.T) {
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Relation{
		OID: 1, Namespace: "public", Name: "orders",
		ReplicaIdentity: 'd',
		Columns: []pgoutput.Column{
			{Key: true, Name: "id"},
			{Name: "note"},
		},
	})
	s.Apply(pgoutput.Begin{XID: 7})
	if _, err := s.Apply(pgoutput.Delete{RelationOID: 1, Old: pgoutput.Tuple{
		Kind:   pgoutput.TupleKey,
		Values: []pgoutput.ColumnValue{{Null: true}, {Null: true}},
	}}); err != nil {
		t.Fatal(err)
	}
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 32, EndLSN: 32,
		CommitTime: time.Date(2026, 8, 21, 0, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatal(err)
	}
	if len(env.Changes[0].Key) != 0 {
		t.Errorf("a null primary key was accepted as an identity: %v", env.Changes[0].Key)
	}
}
