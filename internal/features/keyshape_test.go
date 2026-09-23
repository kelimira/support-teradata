package features_test

import (
	"fmt"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

// Key shape is a per-relation measurement with a documented window-level
// aggregation, and the authored corpus cannot exercise either: every scenario in
// it that measures a shape at all measures exactly one relation, or three
// relations with identical numbers. Mutation testing found seven surviving
// mutations against the corpus alone — a minimum instead of a maximum, a density
// taken from a different relation than its extent, a truncate counted in the
// coverage denominator, and the whole numeric-key test weakened three separate
// ways. These are the cases the corpus does not reach.

// kx builds one transaction of changes at a fixed commit time.
func kx(t *testing.T, ordinal uint64, changes ...evidence.Change) evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-19T02:00:00.000000Z")
	if err != nil {
		t.Fatal(err)
	}
	for i := range changes {
		changes[i].Seq = i
	}
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL,
		Lineage:    "1",
		Begin:      evidence.Position{Raw: "0/1", Ordinal: ordinal - 1},
		Commit:     evidence.Position{Raw: "0/2", Ordinal: ordinal},
		CommitTime: ts, Changes: changes,
	}
}

func key(pairs ...string) map[string]*string {
	out := map[string]*string{}
	for i := 0; i+1 < len(pairs); i += 2 {
		v := pairs[i+1]
		out[pairs[i]] = &v
	}
	return out
}

func kop(o evidence.Operation, table string, k map[string]*string) evidence.Change {
	return evidence.Change{Operation: o, Schema: "s", Table: table, Key: k}
}

// ids returns changes of one operation over a list of integer keys.
func ids(o evidence.Operation, table string, keys ...int) []evidence.Change {
	out := make([]evidence.Change, 0, len(keys))
	for _, k := range keys {
		out = append(out, kop(o, table, key("id", fmt.Sprintf("%d", k))))
	}
	return out
}

func relation(t *testing.T, s features.Set, name string) features.RelationDestruction {
	t.Helper()
	for _, d := range s.Destroyed {
		if d.Relation == "s."+name {
			return d
		}
	}
	t.Fatalf("relation %q is not in the destroyed set", name)
	return features.RelationDestruction{}
}

// THE AGGREGATION, as documented: the window reports the relation whose deleted
// keys reach FURTHEST into its own key space, and BOTH numbers come from that one
// relation.
//
// A minimum would let a shallow purge of one relation speak for a total deletion
// of another, which is the dilution `proportion` and `refill` were each already
// corrected for. Maximising the two numbers independently would pair one table's
// extent with another table's density, which is the defect that made `proportion`
// describe the wrong relation.
func TestTheWindowReportsOneRelationAndItIsTheDeepestReaching(t *testing.T) {
	var changes []evidence.Change
	// Both relations are observed up to key 100.
	for i := 1; i <= 100; i++ {
		changes = append(changes, ids(evidence.OpInsert, "deep", i)...)
		changes = append(changes, ids(evidence.OpInsert, "shallow", i)...)
	}
	// shallow: a low contiguous prefix.       extent 10/100 = 0.1, density 10/10 = 1
	changes = append(changes, ids(evidence.OpDelete, "shallow", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)...)
	// deep: scattered up to the top.          extent 100/100 = 1, density 5/81 = 0.062
	changes = append(changes, ids(evidence.OpDelete, "deep", 20, 40, 60, 80, 100)...)

	s := features.Compute([]evidence.Envelope{kx(t, 0x100, changes...)}, nil)

	if got := relation(t, s, "shallow"); got.PrefixExtent != 0.1 || got.KeyDensity != 1 {
		t.Fatalf("s.shallow measured extent %v density %v, expected 0.1 and 1", got.PrefixExtent, got.KeyDensity)
	}
	deep := relation(t, s, "deep")
	if deep.PrefixExtent != 1 || deep.KeyDensity != 0.062 {
		t.Fatalf("s.deep measured extent %v density %v, expected 1 and 0.062", deep.PrefixExtent, deep.KeyDensity)
	}

	if s.KeyShapeRelation != "s.deep" {
		t.Errorf("the window describes %q; the deepest-reaching relation is s.deep", s.KeyShapeRelation)
	}
	if s.PrefixExtent != deep.PrefixExtent {
		t.Errorf("window extent %v, s.deep %v", s.PrefixExtent, deep.PrefixExtent)
	}
	// The one that matters most: the density must come from the SAME relation as
	// the extent, not from whichever relation happened to be measured last.
	if s.KeyDensity != deep.KeyDensity {
		t.Errorf("window density %v belongs to a different relation than the extent it is reported beside (s.deep is %v)",
			s.KeyDensity, deep.KeyDensity)
	}
	if !s.KeyShapeKnown || s.KeyShapeCoverage != 1 {
		t.Errorf("both relations were measured but coverage is %v, known %v", s.KeyShapeCoverage, s.KeyShapeKnown)
	}
}

// Ties break by relation name, so the report never depends on map iteration.
func TestATieInReachBreaksByRelationName(t *testing.T) {
	var changes []evidence.Change
	for i := 1; i <= 10; i++ {
		changes = append(changes, ids(evidence.OpInsert, "aaa", i)...)
		changes = append(changes, ids(evidence.OpInsert, "zzz", i)...)
	}
	changes = append(changes, ids(evidence.OpDelete, "aaa", 5)...)
	changes = append(changes, ids(evidence.OpDelete, "zzz", 5)...)

	for i := 0; i < 20; i++ {
		s := features.Compute([]evidence.Envelope{kx(t, 0x100, changes...)}, nil)
		if s.KeyShapeRelation != "s.aaa" {
			t.Fatalf("a tie resolved to %q; ties break by relation name", s.KeyShapeRelation)
		}
	}
}

// A truncated relation carries no keys, so key shape is not a question that can
// be asked of it. Counting it against the coverage would report a missing
// measurement that was never possible, and would cap every ETL reload below 1.
func TestATruncatedRelationIsNotAMissingKeyShape(t *testing.T) {
	var changes []evidence.Change
	for i := 1; i <= 10; i++ {
		changes = append(changes, ids(evidence.OpInsert, "kept", i)...)
	}
	changes = append(changes, ids(evidence.OpDelete, "kept", 1, 2)...)
	changes = append(changes, kop(evidence.OpTruncate, "wiped", nil))

	s := features.Compute([]evidence.Envelope{kx(t, 0x100, changes...)}, nil)

	if len(s.Destroyed) != 2 {
		t.Fatalf("expected both relations in the destroyed set, got %d", len(s.Destroyed))
	}
	if s.KeyShapeCoverage != 1 || !s.KeyShapeKnown {
		t.Errorf("coverage is %v (known %v); the truncated relation was counted as a shape that could not be measured",
			s.KeyShapeCoverage, s.KeyShapeKnown)
	}
	if w := relation(t, s, "wiped"); w.KeyShapeKnown {
		t.Error("the truncated relation reports a known key shape; a truncate carries no keys")
	}
}

// Two ways a relation's keys can fail the numeric test, and each has to be tested
// against a relation that ALSO carries usable numeric keys — otherwise the
// conjunction is satisfied by the first term alone and the rest of it is never
// exercised. Measured: against the corpus alone, dropping either of the two
// negative terms left the whole suite green, because no fixture has a relation
// with both a usable key and an unusable one.
func TestOneUnusableKeyDisqualifiesTheWholeRelation(t *testing.T) {
	cases := []struct {
		name          string
		extra         evidence.Change
		wantComposite bool
	}{
		{"a composite key beside a single numeric one",
			kop(evidence.OpDelete, "mixed", key("tenant_id", "t1", "id", "2")), true},
		{"a non-numeric single key beside a numeric one",
			kop(evidence.OpDelete, "mixed", key("id", "01HQ8-not-a-number")), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			changes := ids(evidence.OpInsert, "mixed", 1, 2, 3)
			changes = append(changes, ids(evidence.OpDelete, "mixed", 1)...)
			changes = append(changes, c.extra)

			s := features.Compute([]evidence.Envelope{kx(t, 0x100, changes...)}, nil)
			d := relation(t, s, "mixed")
			if d.KeysNumeric {
				t.Errorf("the relation reports numeric keys although one of its keys is not a single numeric column")
			}
			if d.KeyShapeKnown || d.PrefixExtent != 0 || d.KeyDensity != 0 {
				t.Errorf("an unmeasurable relation carries a key shape: known=%v extent=%v density=%v",
					d.KeyShapeKnown, d.PrefixExtent, d.KeyDensity)
			}
			if d.KeysComposite != c.wantComposite {
				t.Errorf("keys_composite is %v, expected %v; the two reasons must stay distinguishable",
					d.KeysComposite, c.wantComposite)
			}
			if s.KeyShapeCoverage != 0 {
				t.Errorf("the window reports coverage %v over one unmeasurable relation", s.KeyShapeCoverage)
			}
		})
	}
}

// A key range that cannot be turned into a fraction reports unavailable, not
// zero — the same rule one level down. The relation here has numeric keys and an
// observed key space, so it passes every earlier gate, and the extent is still
// undefined because the highest key it is known to reach is zero.
func TestAnUnusableKeyRangeIsUnavailableRatherThanZero(t *testing.T) {
	changes := ids(evidence.OpInsert, "atzero", 0)
	changes = append(changes, ids(evidence.OpDelete, "atzero", 0)...)

	s := features.Compute([]evidence.Envelope{kx(t, 0x100, changes...)}, nil)
	d := relation(t, s, "atzero")
	if !d.KeysNumeric || !d.ExtentObserved {
		t.Fatalf("the fixture does not reach the case it is named for: numeric=%v observed=%v",
			d.KeysNumeric, d.ExtentObserved)
	}
	if d.KeyShapeKnown {
		t.Error("a relation whose key space tops out at zero reported a known extent of 0, " +
			"which is the value this design reads as destruction")
	}
	if s.KeyShapeCoverage != 0 {
		t.Errorf("the window reports coverage %v", s.KeyShapeCoverage)
	}
}

// A relation identified by its whole row has NO key, and reading that as a
// composite one is the confusion #106 records. The two license different
// conclusions: a composite key is a deliberate choice of several columns, this
// is the absence of any choice at all.
func TestWholeRowIdentityIsNotACompositeKey(t *testing.T) {
	kind, payload := "k1", "p1"
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: "s", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", Commit: evidence.Position{Raw: "0/10", Ordinal: 16},
		CommitTime: mustTime(t),
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "vfy", Table: "full_id",
			KeyIsWholeRow: true,
			Key:           map[string]*string{"kind": &kind, "payload": &payload},
			Old:           map[string]*string{"kind": &kind, "payload": &payload},
		}},
	}

	s := features.Compute([]evidence.Envelope{env}, map[string]int{"vfy.full_id": 100})
	if len(s.Destroyed) != 1 {
		t.Fatalf("expected one destroyed relation, got %d", len(s.Destroyed))
	}
	d := s.Destroyed[0]

	if d.KeysComposite {
		t.Error("a relation with no key of its own was reported as composite-keyed")
	}
	if !d.KeysUnkeyed {
		t.Error("a whole-row identity was not reported as unkeyed, so the fact is not " +
			"available to anything downstream")
	}
	if d.KeysNumeric {
		t.Error("a whole-row identity was reported as numerically keyed")
	}
	if d.KeyShapeKnown {
		t.Error("key shape was computed for a relation that has no key")
	}
}

// The converse: a genuine two-column key is still composite, so the assertion
// above is about whole-row identity rather than about column count.
func TestATwoColumnKeyIsStillComposite(t *testing.T) {
	a, b := "1", "tenant-7"
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: "s", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", Commit: evidence.Position{Raw: "0/10", Ordinal: 16},
		CommitTime: mustTime(t),
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "billing", Table: "tenant_usage",
			Key: map[string]*string{"id": &a, "tenant_id": &b},
		}},
	}

	s := features.Compute([]evidence.Envelope{env}, map[string]int{"billing.tenant_usage": 100})
	d := s.Destroyed[0]
	if !d.KeysComposite {
		t.Error("a two-column key is composite and must still be reported as one")
	}
	if d.KeysUnkeyed {
		t.Error("a composite key was reported as no key at all")
	}
}

func mustTime(t *testing.T) evidence.Timestamp {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-08-21T00:00:00.000000Z")
	if err != nil {
		t.Fatalf("timestamp: %v", err)
	}
	return ts
}

// TestFullIdentityWithOneNumericColumnIsStillUnkeyed.
//
// The case the landed tests could not reach. Their FULL key was two
// non-numeric columns, so numericKey failed for an unrelated reason and the
// branch order never mattered. With ONE NUMERIC column the heuristic succeeds,
// and until the protocol byte was consulted first this relation was reported as
// numerically keyed -- with a prefix extent and a key density computed over a
// "key space" that is the whole row, and KeysUnkeyed false so nothing
// downstream could tell (#106).
func TestFullIdentityWithOneNumericColumnIsStillUnkeyed(t *testing.T) {
	var changes []evidence.Change
	for i := 1; i <= 7; i++ {
		v := fmt.Sprintf("%d", i)
		changes = append(changes, evidence.Change{
			Seq: i - 1, Operation: evidence.OpDelete, Schema: "vfy", Table: "counter",
			KeyIsWholeRow: true,
			Key:           map[string]*string{"n": &v},
			Old:           map[string]*string{"n": &v},
		})
	}
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: "s", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", Commit: evidence.Position{Raw: "0/10", Ordinal: 16},
		CommitTime: mustTime(t), Changes: changes,
	}

	s := features.Compute([]evidence.Envelope{env}, map[string]int{"vfy.counter": 9})
	d := s.Destroyed[0]

	if !d.KeysUnkeyed {
		t.Error("a FULL-identity relation with one numeric column was not reported as " +
			"unkeyed; the column count decided instead of the protocol")
	}
	if d.KeysNumeric {
		t.Error("a relation with no key was reported as numerically keyed")
	}
	if d.KeyShapeKnown {
		t.Errorf("key shape was computed for a relation with no key: extent=%v density=%v",
			d.PrefixExtent, d.KeyDensity)
	}
}
