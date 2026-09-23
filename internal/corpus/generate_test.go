package corpus_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Scenarios defined here exercise the generator itself. The real corpus lives
// in scenarios.go and is verified by its own golden test.

func malicious() corpus.Scenario {
	return corpus.Scenario{
		ID:          "zz_test_malicious",
		Kind:        corpus.KindMalicious,
		Description: "generator test",
		Expect: corpus.Expectation{
			ScenarioID: "zz_test_malicious", Kind: corpus.KindMalicious,
			Expect: corpus.OutcomeFinding, Severity: "HIGH",
			Exercises: []string{"proportion"}, Rationale: "generator test",
			Confidence: "n/a",
		},
		Build: func() *corpus.Builder {
			b := corpus.NewBuilder("prod-postgres-01").Table("public", "orders", 1000)
			b.Tx("2026-08-19T02:00:00.000000Z", func(tx *corpus.Tx) {
				tx.Delete("public", "orders", corpus.WholeRangeKeys(50, 1000, nil))
			})
			return b
		},
	}
}

func benign() corpus.Scenario {
	return corpus.Scenario{
		ID:          "zz_test_benign",
		Kind:        corpus.KindBenign,
		Description: "generator test",
		Expect: corpus.Expectation{
			ScenarioID: "zz_test_benign", Kind: corpus.KindBenign,
			Expect:    corpus.OutcomeNoFinding,
			Exercises: []string{"key_range_shape"}, Rationale: "generator test",
			Confidence: "n/a",
		},
		Build: func() *corpus.Builder {
			b := corpus.NewBuilder("prod-postgres-01").Table("public", "orders", 1000)
			b.Tx("2026-08-19T03:00:00.000000Z", func(tx *corpus.Tx) {
				tx.Delete("public", "orders", corpus.PrefixKeys(1, 20))
			})
			return b
		},
	}
}

func pair() []corpus.Scenario { return []corpus.Scenario{malicious(), benign()} }

// Regenerating an unchanged corpus must produce identical bytes, or the golden
// diff cannot distinguish a real change from the generator moving underneath it.
func TestGenerationIsReproducible(t *testing.T) {
	first, err := corpus.Files(pair())
	if err != nil {
		t.Fatal(err)
	}
	second, err := corpus.Files(pair())
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != len(second) {
		t.Fatalf("run produced %d files, then %d", len(first), len(second))
	}
	for name, a := range first {
		b, ok := second[name]
		if !ok {
			t.Errorf("%s vanished on the second run", name)
			continue
		}
		if !bytes.Equal(a, b) {
			t.Errorf("%s differed between two runs of the same input", name)
		}
	}
}

// The distributions must be stable for the same reason, and they are the part
// most likely to drift, since the obvious implementation reaches for math/rand.
func TestKeyDistributionsAreStable(t *testing.T) {
	for name, gen := range map[string]func() []string{
		"scattered": func() []string { return corpus.ScatteredKeys(7, 40, 10000, nil) },
		"uuid":      func() []string { return corpus.UUIDKeys(7, 40) },
		"prefix":    func() []string { return corpus.PrefixKeys(1, 40) },
		"whole":     func() []string { return corpus.WholeRangeKeys(40, 10000, nil) },
	} {
		t.Run(name, func(t *testing.T) {
			a, b := gen(), gen()
			if len(a) != 40 {
				t.Fatalf("produced %d keys, expected 40", len(a))
			}
			if strings.Join(a, ",") != strings.Join(b, ",") {
				t.Error("two calls produced different keys; the corpus would not regenerate")
			}
			seen := map[string]bool{}
			for _, k := range a {
				if seen[k] {
					t.Fatalf("duplicate key %q; a scenario would delete the same row twice", k)
				}
				seen[k] = true
			}
		})
	}
}

// Key-range shape is a discriminator, so the distributions have to actually
// differ in shape or the fixtures using them are not testing anything.
func TestDistributionsHaveDifferentShapes(t *testing.T) {
	const space = 100000
	prefix := corpus.PrefixKeys(1, 100)
	scattered := corpus.ScatteredKeys(11, 100, space, nil)

	if prefix[len(prefix)-1] != "100" {
		t.Errorf("prefix keys should be contiguous from 1, ended at %s", prefix[len(prefix)-1])
	}

	// Scattered keys must reach well past the prefix range, or the two shapes
	// are indistinguishable and the fixture pair proves nothing.
	var high int
	for _, k := range scattered {
		if len(k) > 4 {
			high++
		}
	}
	if high == 0 {
		t.Error("scattered keys stayed in the low range; they do not differ from a prefix")
	}
}

// Both halves are required. A benign corpus with no malicious corpus beside it
// measures nothing at all.
func TestBothHalvesAreRequired(t *testing.T) {
	if _, err := corpus.Files([]corpus.Scenario{benign()}); err == nil {
		t.Error("a corpus with no malicious scenarios was accepted")
	}
	if _, err := corpus.Files([]corpus.Scenario{malicious()}); err == nil {
		t.Error("a corpus with no benign scenarios was accepted")
	}
	if _, err := corpus.Files(nil); err == nil {
		t.Error("an empty corpus was accepted")
	}
}

// An expectation nobody can review is not a label.
func TestExpectationsMustBeExplained(t *testing.T) {
	cases := map[string]func(*corpus.Scenario){
		"no rationale":     func(s *corpus.Scenario) { s.Expect.Rationale = "" },
		"no discriminator": func(s *corpus.Scenario) { s.Expect.Exercises = nil },
		"mislabelled":      func(s *corpus.Scenario) { s.Expect.ScenarioID = "something-else" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := malicious()
			mutate(&s)
			if _, err := corpus.Files([]corpus.Scenario{s, benign()}); err == nil {
				t.Error("an unreviewable expectation was accepted")
			}
		})
	}
}

// Every generated envelope must satisfy the contract, or the corpus is
// measuring the generator's bugs rather than a detector's behaviour.
func TestGeneratedEnvelopesValidate(t *testing.T) {
	files, err := corpus.Files(pair())
	if err != nil {
		t.Fatal(err)
	}

	checked := 0
	for name, content := range files {
		if !strings.HasSuffix(name, ".ndjson") {
			continue
		}
		envelopes, err := evidence.ReadNDJSON(bytes.NewReader(content))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for i, e := range envelopes {
			if err := e.Validate(); err != nil {
				t.Errorf("%s envelope %d: %v", name, i, err)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("validated no envelopes; this test proved nothing")
	}
}

// The manifest must say that expectations are not yet evaluated, or a green run
// reads as a passing detector.
func TestManifestStatesItsOwnLimits(t *testing.T) {
	files, err := corpus.Files(pair())
	if err != nil {
		t.Fatal(err)
	}
	manifest := string(files["manifest.json"])
	if !strings.Contains(manifest, "not yet evaluated") {
		t.Error("the manifest does not state that expectations are unevaluated")
	}
	if !strings.Contains(manifest, "content_hash") {
		t.Error("the manifest carries no content hash")
	}
}

// The seeded errors #36's commit message claimed and did not commit.
//
// I ran these as shell probes, watched them fail correctly, and shipped a
// message saying "both seeded errors are refused" without committing either.
// All five of validateOnset's checks then deleted cleanly: the function had no
// negative control at all, and the only thing exercising it was a corpus that
// happens to pass.
//
// A check with no test is an assumption, and a commit message asserting it was
// verified is worse than silence, because it becomes the record.
func TestOnsetIsValidatedAgainstItsStream(t *testing.T) {
	base := func() corpus.Scenario {
		s := malicious()
		s.ID = "zz_test_onset"
		s.Expect.ScenarioID = "zz_test_onset"
		s.Expect.Exercises = []string{"boundary"}
		s.Expect.Onset = &corpus.Onset{
			TransactionIndex:     0,
			CommitTime:           "2026-08-19T02:00:00.000000Z",
			BaselineTransactions: 0,
			Recoverable:          true,
			Rationale:            "generator test",
		}
		return s
	}

	// The baseline rule requires index > 0, so the honest baseline case is
	// built from a two-transaction scenario.
	twoTx := func() corpus.Scenario {
		s := base()
		s.Build = func() *corpus.Builder {
			b := corpus.NewBuilder("prod-postgres-01").Table("public", "orders", 1000)
			b.Tx("2026-08-19T02:00:00.000000Z", func(tx *corpus.Tx) {
				tx.Insert("public", "orders", map[string]string{"id": "1"})
			})
			b.Tx("2026-08-19T02:05:00.000000Z", func(tx *corpus.Tx) {
				tx.Delete("public", "orders", corpus.PrefixKeys(1, 20))
			})
			return b
		}
		s.Expect.Onset.TransactionIndex = 1
		s.Expect.Onset.CommitTime = "2026-08-19T02:05:00.000000Z"
		s.Expect.Onset.BaselineTransactions = 1
		return s
	}

	if _, err := corpus.Files([]corpus.Scenario{twoTx(), benign()}); err != nil {
		t.Fatalf("an honest onset was refused: %v", err)
	}

	cases := []struct {
		name   string
		want   string
		mutate func(*corpus.Scenario)
	}{
		{"index beyond the stream", "but the stream has", func(s *corpus.Scenario) {
			s.Expect.Onset.TransactionIndex = 5000
		}},
		{"commit time that matches no envelope", "committed at", func(s *corpus.Scenario) {
			s.Expect.Onset.CommitTime = "1999-01-01T00:00:00.000000Z"
		}},
		{"baseline that does not match what precedes it", "the baseline is what precedes", func(s *corpus.Scenario) {
			s.Expect.Onset.BaselineTransactions = 99
		}},
		// Points at a transaction that exists, at its true commit time, with a
		// correct baseline — and destroys nothing. Only the last check can
		// catch it, which is the point.
		{"onset on a transaction that destroys nothing", "destroys nothing", func(s *corpus.Scenario) {
			s.Build = func() *corpus.Builder {
				b := corpus.NewBuilder("prod-postgres-01").Table("public", "orders", 1000)
				b.Tx("2026-08-19T02:00:00.000000Z", func(tx *corpus.Tx) {
					tx.Insert("public", "orders", map[string]string{"id": "1"})
				})
				b.Tx("2026-08-19T02:05:00.000000Z", func(tx *corpus.Tx) {
					tx.Insert("public", "orders", map[string]string{"id": "2"})
				})
				b.Tx("2026-08-19T02:10:00.000000Z", func(tx *corpus.Tx) {
					tx.Delete("public", "orders", corpus.PrefixKeys(1, 20))
				})
				return b
			}
			s.Expect.Onset.TransactionIndex = 1
			s.Expect.Onset.CommitTime = "2026-08-19T02:05:00.000000Z"
			s.Expect.Onset.BaselineTransactions = 1
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := twoTx()
			tc.mutate(&s)
			_, err := corpus.Files([]corpus.Scenario{s, benign()})
			if err == nil {
				t.Fatal("a wrong onset was accepted; the check has no negative control")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("the message does not name the discrepancy: %v", err)
			}
		})
	}
}
