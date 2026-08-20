package features_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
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
// They do: density falls to zero, which a binary feature would read as
// "scattered", the answer it gives for destruction.
func TestKeyFeaturesBecomeInapplicableOnUUIDKeys(t *testing.T) {
	sets := load(t)
	monotonic, uuid := sets["ben-06-purge-monotonic-key"], sets["ben-07-purge-uuid-key"]

	if !monotonic.NumericKeys {
		t.Error("ben-06 should have numeric keys")
	}
	if uuid.NumericKeys {
		t.Fatal("ben-07 should not have numeric keys; the fixture is not testing what it claims")
	}
	if uuid.KeyDensity != 0 || uuid.PrefixExtent != 0 {
		t.Errorf("key features reported values for a UUID key: density %v, extent %v", uuid.KeyDensity, uuid.PrefixExtent)
	}
	// The consequence, stated as a test so it cannot be forgotten: a consumer
	// reading these as numbers rather than as inapplicable would treat routine
	// work as destruction.
	if monotonic.KeyDensity == uuid.KeyDensity {
		t.Error("the two report the same density; the fixture pair proves nothing")
	}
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
	if composite.NumericKeys || uuid.NumericKeys {
		t.Error("neither should report usable numeric keys")
	}
	// Both report zero for the key features, which is why the flag has to exist.
	if composite.PrefixExtent != 0 || uuid.PrefixExtent != 0 {
		t.Error("expected both to report an unavailable prefix extent")
	}
	t.Logf("composite: numeric=%v composite=%v | uuid: numeric=%v composite=%v",
		composite.NumericKeys, composite.CompositeKeys, uuid.NumericKeys, uuid.CompositeKeys)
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
