package features_test

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
)

const corpusDir = "../../testdata/corpus"

func load(t *testing.T) map[string]features.Set {
	t.Helper()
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
		out[strings.TrimSuffix(e.Name(), ".ndjson")] = features.Compute(envelopes)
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

// Measured, and it is the cold-start problem rather than a curiosity.
//
// ben-08 is a benign unbatched purge; mal-01 is destruction. They separate only
// on history — four nights against one event. Every within-run feature agrees,
// including prefix extent, which was expected to carry this pair.
//
// If a within-run feature ever separates them, this test fails and that is good
// news worth noticing.
func TestUnbatchedPurgeAndMassDeleteSeparateOnlyOnHistory(t *testing.T) {
	sets := load(t)
	benign, attack := sets["ben-08-purge-unbatched"], sets["mal-01-mass-delete"]

	if benign.PrefixExtent != attack.PrefixExtent {
		t.Errorf("prefix extent now separates them (%v vs %v). The finding recorded in the design has changed; update it.",
			benign.PrefixExtent, attack.PrefixExtent)
	}
	// Why it cannot separate them: a job that only deletes never reveals how
	// far the relation's keys actually reach, so its deleted range looks like
	// the whole table.
	if benign.ExtentObserved {
		t.Error("ben-08 now observes its relation's extent; prefix extent may have become usable here")
	}
	if benign.DistinctDays <= attack.DistinctDays {
		t.Error("history no longer separates them, and nothing else did")
	}
}

// Measured. The erasure sweep and an attacker mimicking it agree on every
// structural feature and differ only in when the transactions landed — and
// pacing is the one thing an attacker changes for free.
func TestErasureAndItsMimicSeparateOnlyOnTiming(t *testing.T) {
	sets := load(t)
	benign, attack := sets["ben-10-gdpr-erasure"], sets["mal-10a-erasure-mimic"]

	sep := features.Separate(benign, attack, features.Pair{})
	for _, d := range sep.Differences {
		switch d.Feature {
		case "median_gap", "span_seconds":
		default:
			t.Errorf("%s now separates them (%s vs %s). The design records that only timing does; update it.",
				d.Feature, d.A, d.B)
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
