package pgoutput_test

import (
	"strings"
	"testing"
	"time"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/pgoutput"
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
	for oid, name := range map[uint32]string{1: "a", 2: "b", 3: "c"} {
		s.Apply(pgoutput.Relation{OID: oid, Namespace: "public", Name: name,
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
	named := map[string]bool{}
	for _, c := range env.Changes {
		if c.Operation != evidence.OpTruncate {
			t.Errorf("change is %s, expected TRUNCATE", c.Operation)
		}
		named[c.Table] = true
	}
	for _, want := range []string{"a", "b", "c"} {
		if !named[want] {
			t.Errorf("relation %s was truncated and does not appear", want)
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
