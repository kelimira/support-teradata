package features_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

const corpusDir = "../../testdata/corpus"

func load(t *testing.T) map[string]features.Set {
	t.Helper()
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]map[string]int{}
	for _, e := range manifest.Scenarios {
		tables[e.ScenarioID] = e.Tables
	}

	entries, err := os.ReadDir(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]features.Set{}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".ndjson" {
			continue
		}
		f, err := os.Open(filepath.Join(corpusDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		envelopes, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", e.Name(), err)
		}
		out[strings.TrimSuffix(e.Name(), ".ndjson")] = features.Compute(envelopes, tables[strings.TrimSuffix(e.Name(), ".ndjson")])
	}
	if len(out) == 0 {
		t.Fatal("loaded no scenarios; this test proved nothing")
	}
	return out
}

// read returns one scenario's envelopes, for the tests that need to build a
// window out of more than one of them.
func read(t *testing.T, id string) []evidence.Envelope {
	t.Helper()
	f, err := os.Open(filepath.Join(corpusDir, id+".ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	envelopes, err := evidence.ReadNDJSON(f)
	if err != nil {
		t.Fatalf("%s: %v", id, err)
	}
	return envelopes
}

// The product hypothesis, checked mechanically. A pair that stops separating is
// a result about the product, not a defect — so this reports which features do
// the work rather than only that some feature does.
func TestRiskyPairsSeparate(t *testing.T) {
	sets := load(t)

	for _, p := range features.RiskyPairs {
		t.Run(p.A+"_vs_"+p.B, func(t *testing.T) {
			a, okA := sets[p.A]
			b, okB := sets[p.B]
			if !okA || !okB {
				t.Fatalf("a scenario is missing; the pair is meaningless alone")
			}
			sep := features.Separate(a, b, p)
			if !sep.Separates {
				t.Fatalf("no feature separates these. That is an answer about the product hypothesis, not a bug to tune away: %s", p.Why)
			}
			names := make([]string, 0, len(sep.Differences))
			for _, d := range sep.Differences {
				names = append(names, d.Feature)
			}
			t.Logf("separates on: %s", strings.Join(names, ", "))
		})
	}
}

// The corrected finding. An earlier version of this test was named for a claim
// it could not check: it compared prefix extent, extent-observed and distinct
// days, and passed while the claim itself — that only history separates them —
// was false.
//
// It was false because the feature set omitted proportion, which the design
// calls the primary signal and which needs no history at all. Reaching a
// cold-start conclusion with the one history-free feature excluded is the
// mistake this test now exists to prevent.
func TestProportionSeparatesTheUnbatchedPurgeFromDestructionWithoutHistory(t *testing.T) {
	sets := load(t)
	benign, attack := sets["ben-08-purge-unbatched"], sets["mal-01-mass-delete"]

	if !benign.ProportionKnown || !attack.ProportionKnown {
		t.Fatal("proportion is unavailable; the measurement would repeat the original omission")
	}
	if benign.Proportion >= attack.Proportion {
		t.Fatalf("proportion does not separate them: benign %v, attack %v", benign.Proportion, attack.Proportion)
	}
	t.Logf("proportion separates without history: benign %v, attack %v", benign.Proportion, attack.Proportion)

	// Prefix extent still does not, and the reason is worth keeping: a job that
	// only deletes never reveals how far its relation's keys reach.
	if benign.PrefixExtent != attack.PrefixExtent {
		t.Errorf("prefix extent now separates them (%v vs %v); the recorded reasoning has changed",
			benign.PrefixExtent, attack.PrefixExtent)
	}
}

// Refill is the discriminator the design assigns to separate an ETL reload from
// a truncate attack, and it was blind to both: a truncate carries no row count,
// so neither contributed to it and both reported zero.
func TestRefillSeparatesAnETLReloadFromATruncateAttack(t *testing.T) {
	sets := load(t)
	reload, attack := sets["ben-11-etl-reload-same-transaction"], sets["mal-04-truncate-several"]

	// The separation lives in the presence field, because a truncate carries no
	// row count and there is no honest ratio to compute. Folding it into the
	// ratio made three decoy rows score like a five-thousand-row reload.
	if !reload.RefillAfterTruncate {
		t.Error("the ETL reload does not register as refilled after truncate")
	}
	if attack.RefillAfterTruncate {
		t.Error("the truncate attack registers as refilled; it inserts nothing")
	}
	t.Logf("reload refill_after_truncate=%v, attack=%v", reload.RefillAfterTruncate, attack.RefillAfterTruncate)
}

// The flag exists to stop a consumer trusting a prefix extent of 1.0 that is an
// artefact of only ever having seen deletions. As a single global bool, one
// insert into an unrelated table set it true while every deleted relation
// remained unobserved.
func TestExtentObservedIsPerRelation(t *testing.T) {
	sets := load(t)
	if s := sets["mal-05-ransom-note"]; s.ExtentObserved {
		t.Errorf("mal-05 reports its extent observed, but it inserts only into a relation it never deletes from; "+
			"its prefix extent of %v is a deletion artefact", s.PrefixExtent)
	}
}

// Measured. The erasure sweep and an attacker mimicking it agree on every
// structural feature and differ only in when the transactions landed — and
// pacing is the one thing an attacker changes for free.
func TestErasureAndItsMimicSeparateOnlyOnTiming(t *testing.T) {
	sets := load(t)
	benign, attack := sets["ben-10-gdpr-erasure"], sets["mal-10a-erasure-mimic"]

	sep := features.Separate(benign, attack, features.Pair{})

	// Every separating feature must be temporal, because the finding is that
	// only timing separates them and a patient attacker changes timing for
	// free. A STRUCTURAL feature appearing here would be good news and must
	// fail this test so it gets noticed.
	temporal := map[string]bool{"median_gap": true, "span_seconds": true, "distinct_days": true}
	for _, d := range sep.Differences {
		if !temporal[d.Feature] {
			t.Errorf("%s now separates them (%s vs %s), and it is not a timing feature. "+
				"The design records that only timing does; update it.", d.Feature, d.A, d.B)
		}
	}
	if len(sep.Differences) == 0 {
		t.Error("nothing separates them at all, not even timing")
	}
}

// ben-07 predicted that key-shape features become meaningless on a UUID key.
// They do, and the fix for #54 must not quietly make them mean something again:
// a UUID-keyed relation reports UNAVAILABLE, and its zeros are not a value.
func TestKeyFeaturesBecomeInapplicableOnUUIDKeys(t *testing.T) {
	sets := load(t)
	monotonic, uuid := sets["ben-06-purge-monotonic-key"], sets["ben-07-purge-uuid-key"]

	if !monotonic.KeyShapeKnown || monotonic.KeyShapeCoverage != 1 {
		t.Errorf("ben-06 should have a fully measurable key shape: known=%v coverage=%v",
			monotonic.KeyShapeKnown, monotonic.KeyShapeCoverage)
	}
	if uuid.KeyShapeCoverage != 0 {
		t.Fatalf("ben-07 measured a key shape on a UUID key (coverage %v); the fixture is not testing what it claims",
			uuid.KeyShapeCoverage)
	}
	for _, d := range uuid.Destroyed {
		if d.KeysNumeric {
			t.Errorf("%s reports numeric keys on a UUIDv4 primary key", d.Relation)
		}
		if d.KeyShapeKnown {
			t.Errorf("%s reports a known key shape on a UUIDv4 primary key", d.Relation)
		}
	}
	if uuid.KeyDensity != 0 || uuid.PrefixExtent != 0 {
		t.Errorf("key features reported values for a UUID key: density %v, extent %v", uuid.KeyDensity, uuid.PrefixExtent)
	}
	// The consequence, stated as a test so it cannot be forgotten: a consumer
	// reading these as numbers rather than as inapplicable would treat routine
	// work as destruction. The pair separates on AVAILABILITY, which is the
	// honest form of the claim — comparing 1 against an unmeasured 0 would rank
	// "we could not measure this" as the strongest signal in the report.
	sep := features.Separate(monotonic, uuid, features.Pair{})
	for _, d := range sep.Differences {
		if d.Feature == "prefix_extent" || d.Feature == "key_density" {
			t.Errorf("%s was compared (%s vs %s) although one side measured no key shape", d.Feature, d.A, d.B)
		}
	}
	var sawAvailability bool
	for _, d := range sep.Differences {
		if d.Feature == "key_shape_coverage" || d.Feature == "key_shape_known" {
			sawAvailability = true
		}
	}
	if !sawAvailability {
		t.Error("the pair does not separate on key-shape availability, which is the whole point of ben-07")
	}
}

// #54, and the reason this fix exists: a relation whose keys carry no order must
// not take the key shape of the relations beside it with it.
//
// Measured before the fix: ben-06 alone reports prefix_extent 0.283 and
// key_density 1; the same envelopes with ben-07's UUID-keyed purge appended
// report 0 and 0, and the capture comparison withheld both with "keys were not
// all single numeric columns". Only the company the relation kept had changed.
func TestOneUnorderedRelationDoesNotDisableKeyShapeForTheOthers(t *testing.T) {
	numeric := read(t, "ben-06-purge-monotonic-key")
	uuid := read(t, "ben-07-purge-uuid-key")

	alone := features.Compute(numeric, nil)
	together := features.Compute(append(append([]evidence.Envelope{}, numeric...), uuid...), nil)

	if !alone.KeyShapeKnown {
		t.Fatal("ben-06 alone has no measurable key shape; this test cannot show anything")
	}
	if together.KeyShapeCoverage == 0 {
		t.Fatal("a UUID-keyed relation in the same window erased key shape for every relation in it")
	}
	if together.PrefixExtent != alone.PrefixExtent || together.KeyDensity != alone.KeyDensity {
		t.Errorf("the numeric relation's key shape changed because of the company it kept: "+
			"alone extent=%v density=%v, together extent=%v density=%v",
			alone.PrefixExtent, alone.KeyDensity, together.PrefixExtent, together.KeyDensity)
	}
	if together.KeyShapeRelation != alone.KeyShapeRelation {
		t.Errorf("the aggregate describes %q in one window and %q in the other",
			alone.KeyShapeRelation, together.KeyShapeRelation)
	}

	// And the mixture is reported as a mixture rather than as a clean answer.
	if together.KeyShapeKnown {
		t.Error("a window containing an unmeasurable relation reported full key-shape coverage")
	}
	if together.KeyShapeCoverage != 0.5 {
		t.Errorf("coverage is %v; one of two relations that lost rows had a measurable shape", together.KeyShapeCoverage)
	}
	t.Logf("alone: extent=%v density=%v coverage=%v | together: extent=%v density=%v coverage=%v",
		alone.PrefixExtent, alone.KeyDensity, alone.KeyShapeCoverage,
		together.PrefixExtent, together.KeyDensity, together.KeyShapeCoverage)
}

// A relation that could not be measured must report unavailable, never zero.
// Zero extent is the answer this design reads as destruction, so scoring an
// absent measurement as zero turns a routine purge into an attack.
func TestAnUnmeasurableRelationReportsUnavailableRatherThanZero(t *testing.T) {
	sets := load(t)
	for id, s := range sets {
		for _, d := range s.Destroyed {
			if d.KeyShapeKnown {
				continue
			}
			if d.PrefixExtent != 0 || d.KeyDensity != 0 {
				t.Errorf("%s/%s carries key-shape numbers (%v, %v) while reporting them unknown",
					id, d.Relation, d.PrefixExtent, d.KeyDensity)
			}
		}
		// The aggregate obeys the same rule.
		if s.KeyShapeCoverage == 0 && (s.PrefixExtent != 0 || s.KeyDensity != 0 || s.KeyShapeRelation != "") {
			t.Errorf("%s reports no measurable relation but carries extent=%v density=%v relation=%q",
				id, s.PrefixExtent, s.KeyDensity, s.KeyShapeRelation)
		}
	}
}

// The documented aggregation, asserted so the prose and the code cannot drift:
// the window reports the shape of the relation whose deleted keys reach furthest
// into its own key space, and BOTH numbers come from that one relation.
func TestTheWindowReportsTheDeepestReachingRelation(t *testing.T) {
	sets := load(t)
	checked := 0
	for id, s := range sets {
		if s.KeyShapeCoverage == 0 {
			continue
		}
		checked++
		var best *features.RelationDestruction
		for i := range s.Destroyed {
			d := &s.Destroyed[i]
			if !d.KeyShapeKnown {
				continue
			}
			if best == nil || d.PrefixExtent > best.PrefixExtent {
				best = d
			}
		}
		if best == nil {
			t.Errorf("%s reports coverage %v with no measured relation", id, s.KeyShapeCoverage)
			continue
		}
		if s.KeyShapeRelation != best.Relation || s.PrefixExtent != best.PrefixExtent || s.KeyDensity != best.KeyDensity {
			t.Errorf("%s: window reports %q extent=%v density=%v; the deepest-reaching relation is %q extent=%v density=%v",
				id, s.KeyShapeRelation, s.PrefixExtent, s.KeyDensity,
				best.Relation, best.PrefixExtent, best.KeyDensity)
		}
	}
	if checked == 0 {
		t.Fatal("no scenario measured a key shape; this test proved nothing")
	}
	t.Logf("checked %d scenarios", checked)
}

// Features are a pure function of the evidence.
func TestComputeIsDeterministic(t *testing.T) {
	first := load(t)
	second := load(t)
	for id, a := range first {
		if !reflect.DeepEqual(a, second[id]) {
			t.Errorf("%s produced different features on a second pass", id)
		}
	}
}

// The structural gap that let a claimed fix ship unfixed: nothing asserted that
// Compute is invariant under permutation, so a feature reading slice position
// rather than commit time passed every test.
//
// TestComputeIsDeterministic re-reads the same files in the same order and
// proves only that the code is not randomised. This proves the property the
// package actually claims.
func TestComputeIsInvariantUnderPermutation(t *testing.T) {
	manifest, err := corpus.LoadManifest(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	tables := map[string]map[string]int{}
	for _, e := range manifest.Scenarios {
		tables[e.ScenarioID] = e.Tables
	}

	checked := 0
	for _, entry := range manifest.Scenarios {
		f, err := os.Open(filepath.Join(corpusDir, entry.File))
		if err != nil {
			t.Fatal(err)
		}
		envelopes, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(envelopes) < 3 {
			continue
		}
		checked++

		inOrder := features.Compute(envelopes, tables[entry.ScenarioID])

		// A deterministic shuffle: reverse, then interleave. Delivery order is
		// an accident of transport; commit time is the contract.
		shuffled := make([]evidence.Envelope, 0, len(envelopes))
		for i := len(envelopes) - 1; i >= 0; i-- {
			shuffled = append(shuffled, envelopes[i])
		}
		for i := 0; i+1 < len(shuffled); i += 2 {
			shuffled[i], shuffled[i+1] = shuffled[i+1], shuffled[i]
		}

		if got := features.Compute(shuffled, tables[entry.ScenarioID]); !reflect.DeepEqual(inOrder, got) {
			t.Errorf("%s: features changed under permutation\n  in order: span=%v median_gap=%v\n  shuffled: span=%v median_gap=%v",
				entry.ScenarioID, inOrder.SpanSeconds, inOrder.MedianGap, got.SpanSeconds, got.MedianGap)
		}
	}
	if checked == 0 {
		t.Fatal("permuted no scenarios; this test proved nothing")
	}
	t.Logf("checked %d scenarios under permutation", checked)
}

// ProportionKnown previously meant "any denominator resolved", so a run whose
// largest destruction was in an unsized relation reported a small number as
// confident. That is the inversion the field exists to prevent, one level up.
func TestProportionOverAPartialDenominatorIsNotConfident(t *testing.T) {
	ts, err := evidence.NewTimestampFromLayout("2026-08-19T02:00:00.000000Z")
	if err != nil {
		t.Fatal(err)
	}
	id := "1"
	del := func(schema, table string, n int) []evidence.Change {
		out := make([]evidence.Change, n)
		for i := range out {
			out[i] = evidence.Change{
				Seq: i, Operation: evidence.OpDelete, Schema: schema, Table: table,
				Key: map[string]*string{"id": &id},
			}
		}
		return out
	}
	env := func(ordinal uint64, changes []evidence.Change) evidence.Envelope {
		return evidence.Envelope{
			SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL,
			Lineage: "1", Begin: evidence.Position{Raw: "0/1", Ordinal: ordinal - 1},
			Commit: evidence.Position{Raw: "0/2", Ordinal: ordinal}, CommitTime: ts, Changes: changes,
		}
	}

	// One row of a sized relation, and a great deal of an unsized one.
	partial := features.Compute(
		[]evidence.Envelope{env(0x100, del("s", "sized", 1)), env(0x200, del("s", "unsized", 5000))},
		map[string]int{"s.sized": 1000},
	)
	if partial.ProportionKnown {
		t.Errorf("a run whose largest destruction was in an unsized relation reported proportion %v as confident",
			partial.Proportion)
	}
	if partial.ProportionCoverage != 0.5 {
		t.Errorf("coverage is %v; one of two destroyed relations had a denominator", partial.ProportionCoverage)
	}
	t.Logf("partial: proportion=%v known=%v coverage=%v", partial.Proportion, partial.ProportionKnown, partial.ProportionCoverage)

	full := features.Compute(
		[]evidence.Envelope{env(0x100, del("s", "sized", 500))},
		map[string]int{"s.sized": 1000},
	)
	if !full.ProportionKnown || full.ProportionCoverage != 1 {
		t.Errorf("a fully-sized run reported known=%v coverage=%v", full.ProportionKnown, full.ProportionCoverage)
	}
}

// The truncate and delete paths disagreed about a size of zero: truncating
// reported "100% removed, known" while deleting reported "unavailable".
func TestTruncateAndDeleteAgreeOnAnUnusableDenominator(t *testing.T) {
	ts, _ := evidence.NewTimestampFromLayout("2026-08-19T02:00:00.000000Z")
	id := "1"
	mk := func(op evidence.Operation) features.Set {
		c := evidence.Change{Seq: 0, Operation: op, Schema: "s", Table: "t"}
		if op == evidence.OpDelete {
			c.Key = map[string]*string{"id": &id}
		}
		return features.Compute([]evidence.Envelope{{
			SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL,
			Lineage: "1", Begin: evidence.Position{Raw: "0/1", Ordinal: 0xFF},
			Commit: evidence.Position{Raw: "0/2", Ordinal: 0x100}, CommitTime: ts,
			Changes: []evidence.Change{c},
		}}, map[string]int{"s.t": 0})
	}

	deleted, truncated := mk(evidence.OpDelete), mk(evidence.OpTruncate)
	if deleted.ProportionKnown != truncated.ProportionKnown {
		t.Errorf("the two paths disagree on a zero size: delete known=%v, truncate known=%v",
			deleted.ProportionKnown, truncated.ProportionKnown)
	}
	if truncated.ProportionKnown {
		t.Errorf("a relation recorded as empty reported a known proportion of %v when truncated", truncated.Proportion)
	}
}

// A composite key is not an unordered key. Reporting the same zeros for both
// means a consumer cannot tell "the keys carry no order" from "the keys are
// ordered and this code cannot say by which column".
func TestCompositeKeysAreDistinguishableFromUnorderedOnes(t *testing.T) {
	sets := load(t)
	composite := sets["ben-18-purge-composite-key"]
	uuid := sets["ben-07-purge-uuid-key"]

	if !composite.CompositeKeys {
		t.Fatal("the composite-key scenario does not report composite keys; the fixture is not testing what it claims")
	}
	if uuid.CompositeKeys {
		t.Error("a UUID key reported as composite")
	}
	if composite.KeyShapeCoverage != 0 || uuid.KeyShapeCoverage != 0 {
		t.Errorf("neither should measure a key shape: composite coverage=%v, uuid coverage=%v",
			composite.KeyShapeCoverage, uuid.KeyShapeCoverage)
	}
	// Both report zero for the key features, which is why the flag has to exist.
	if composite.PrefixExtent != 0 || uuid.PrefixExtent != 0 {
		t.Error("expected both to report an unavailable prefix extent")
	}
	// The per-relation flags are what separate the two reasons, and the composite
	// case must not be reported as "the keys carry no order".
	for _, d := range composite.Destroyed {
		if !d.KeysComposite {
			t.Errorf("%s does not report a composite key", d.Relation)
		}
	}
	for _, d := range uuid.Destroyed {
		if d.KeysComposite {
			t.Errorf("%s reports a UUIDv4 key as composite", d.Relation)
		}
	}
	t.Logf("composite: coverage=%v composite_keys=%v | uuid: coverage=%v composite_keys=%v",
		composite.KeyShapeCoverage, composite.CompositeKeys, uuid.KeyShapeCoverage, uuid.CompositeKeys)
}

// MaxDestructive fails OPEN: a broken one reports zero, and zero is under every
// ceiling, so every declared volume dimension would match no matter how much a
// single transaction removed. Silent, and invisible in every report.
//
// Its only assertions were against hand-built Sets, so "always zero" survived
// the whole suite. These come from real corpus streams.
func TestMaxDestructiveIsComputedFromRealStreams(t *testing.T) {
	sets := load(t)
	want := map[string]int{
		"ben-06-purge-monotonic-key":         10,
		"mal-06-evasion-shaped-like-a-purge": 10,
		"ben-08-purge-unbatched":             2000,
		"mal-01-mass-delete":                 572,
		"mal-04-truncate-several":            3,
	}
	for id, expected := range want {
		s, ok := sets[id]
		if !ok {
			t.Errorf("%s is missing from the corpus", id)
			continue
		}
		if s.MaxDestructive != expected {
			t.Errorf("%s: largest destructive transaction is %d, expected %d",
				id, s.MaxDestructive, expected)
		}
	}
	// ben-08 and mal-01 are the pair the design calls volumetrically identical,
	// and their largest transactions differ by more than threefold. Worth
	// asserting so the claim and the number cannot drift apart.
	if sets["ben-08-purge-unbatched"].MaxDestructive <= sets["mal-01-mass-delete"].MaxDestructive {
		t.Error("the unbatched purge no longer has the larger single transaction")
	}
}
