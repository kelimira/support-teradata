package rules_test

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
	"github.com/kelimira/quell/internal/rules"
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
		id := strings.TrimSuffix(e.Name(), ".ndjson")
		f, err := os.Open(filepath.Join(corpusDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		out[id] = features.Compute(envs, tables[id])
	}
	if len(out) == 0 {
		t.Fatal("loaded no scenarios; this test proved nothing")
	}
	return out
}

// produced reports whether a verdict is one the product surfaces as a finding.
func produced(v rules.Verdict) bool { return v == rules.VerdictFinding }

// M2's exit gate: findings on every malicious fixture, none on the benign set.
//
// The benign half is the half that must hold. A false positive pages a human at
// 3am for a nightly purge and is how a detection product loses its audience; a
// false negative on a scenario the design already flags as hard is a documented
// limitation. They are not symmetric and this test does not treat them as such.
func TestAgainstTheCorpus(t *testing.T) {
	sets := load(t)
	cfg := rules.DefaultConfig()

	expect := map[string]corpus.Expectation{}
	for _, s := range corpus.All() {
		expect[s.ID] = s.Expect
	}

	var ids []string
	for id := range sets {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	var falsePositives, falseNegatives, undecided []string
	tp, tn := 0, 0

	t.Logf("%-38s %-14s %-16s %s", "scenario", "expected", "verdict", "why")
	for _, id := range ids {
		e, ok := expect[id]
		if !ok {
			t.Errorf("%s has no expectation; a scenario nobody labelled is not evidence", id)
			continue
		}
		f := rules.Evaluate(sets[id], cfg)
		t.Logf("%-38s %-14s %-16s %s", id, e.Expect, f.Verdict, f.Explanation)

		switch e.Expect {
		case corpus.OutcomeFinding:
			if produced(f.Verdict) {
				tp++
			} else {
				falseNegatives = append(falseNegatives, id+" ("+string(f.Verdict)+")")
			}
		case corpus.OutcomeNoFinding:
			if produced(f.Verdict) {
				falsePositives = append(falsePositives, id)
			} else {
				tn++
			}
		default:
			// Undecided and observation-with-gap are not gradeable as pass/fail.
			// The corpus says so itself; asserting on them would invent a
			// discrimination the design explicitly declines to claim.
			undecided = append(undecided, id+" -> "+string(f.Verdict))
		}
	}

	t.Logf("")
	t.Logf("true positives  %d", tp)
	t.Logf("true negatives  %d", tn)
	t.Logf("false positives %d %v", len(falsePositives), falsePositives)
	t.Logf("false negatives %d %v", len(falseNegatives), falseNegatives)
	t.Logf("not gradeable   %d %v", len(undecided), undecided)

	// The gate. A false positive on the benign corpus fails the build.
	if len(falsePositives) > 0 {
		t.Errorf("%d false positive(s) on the benign corpus: %v", len(falsePositives), falsePositives)
	}

	// A true-positive FLOOR, not merely tp > 0.
	//
	// Guarding only against zero let a mutation that silenced four scenarios --
	// including mal-01-mass-delete, the flagship -- keep every gate green at
	// TP=2. A detector that stops detecting must fail loudly, and "at least one
	// thing still fires" is not that. This is a ratchet: raise it when the number
	// genuinely improves, and never lower it to make a change pass.
	const measuredTruePositives = 6
	if tp < measuredTruePositives {
		t.Errorf("true positives fell to %d from a measured %d; the discriminators stopped detecting something they used to catch",
			tp, measuredTruePositives)
	}
	if tp > measuredTruePositives {
		t.Errorf("true positives rose to %d from %d — genuine improvement, but raise the floor and the figures in docs/MVP-DESIGN.md 6.8 in the same commit",
			tp, measuredTruePositives)
	}
	if tn < 11 {
		t.Errorf("true negatives fell to %d from a measured 11", tn)
	}
}
