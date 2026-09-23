package corpus_test

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/replay"
	"github.com/elastio/database-monitoring-agent/internal/source/fixture"
)

var update = flag.Bool("update-corpus", false, "regenerate testdata/corpus")

const corpusDir = "../../testdata/corpus"

// The corpus on disk must match what the generator produces, or the committed
// fixtures and the scenarios that describe them have drifted apart and every
// result computed from them is suspect.
func TestCorpusMatchesDisk(t *testing.T) {
	files, err := corpus.Files(corpus.All())
	if err != nil {
		t.Fatal(err)
	}

	if *update {
		if err := corpus.Write(corpusDir, corpus.All()); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %d files to %s", len(files), corpusDir)
		return
	}

	for name, want := range files {
		got, err := os.ReadFile(filepath.Join(corpusDir, name))
		if err != nil {
			t.Fatalf("%v (run: go test ./internal/corpus -update-corpus)", err)
		}
		if !bytes.Equal(want, got) {
			t.Errorf("%s differs from the generator; regenerate and review the diff", name)
		}
	}

	entries, err := os.ReadDir(corpusDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if _, expected := files[e.Name()]; !expected {
			t.Errorf("%s is on disk but no scenario produces it; a stale fixture keeps contributing to every result", e.Name())
		}
	}
}

// Every scenario must survive the whole pipeline, not merely serialize.
func TestEveryScenarioReplays(t *testing.T) {
	scenarios := corpus.All()
	if len(scenarios) == 0 {
		t.Fatal("no scenarios; this test proved nothing")
	}

	for _, s := range scenarios {
		t.Run(s.ID, func(t *testing.T) {
			path := filepath.Join(corpusDir, s.ID+".ndjson")
			src, err := fixture.OpenFile(s.ID, path)
			if err != nil {
				t.Fatalf("%v (run: go test ./internal/corpus -update-corpus)", err)
			}
			defer src.Close()

			result, err := replay.Run(context.Background(), src, ledger.NewMemory())
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Rejected) != 0 {
				t.Errorf("%d envelopes were rejected: %+v", len(result.Rejected), result.Rejected[0])
			}
			if result.Envelopes == 0 {
				t.Error("replayed no envelopes")
			}
			if result.Accepted != result.Envelopes {
				t.Errorf("read %d envelopes but accepted %d; a scenario should not contain redelivery unless it is about redelivery",
					result.Envelopes, result.Accepted)
			}

			// Replaying twice must agree byte for byte, per scenario rather
			// than only in aggregate.
			first, err := replay.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			src2, err := fixture.OpenFile(s.ID, path)
			if err != nil {
				t.Fatal(err)
			}
			defer src2.Close()
			again, err := replay.Run(context.Background(), src2, ledger.NewMemory())
			if err != nil {
				t.Fatal(err)
			}
			second, err := replay.Marshal(again)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(first, second) {
				t.Error("two replays of the same scenario produced different results")
			}
		})
	}
}

// The pairs are the point. A fixture designed to defeat a discriminator is only
// meaningful beside the one it was derived from, so the pairs must actually
// exist and must actually differ.
func TestDiscriminatorPairsExistAndDiffer(t *testing.T) {
	pairs := [][2]string{
		{"ben-06-purge-monotonic-key", "ben-07-purge-uuid-key"},              // key-range shape fails on the second
		{"ben-06-purge-monotonic-key", "ben-08-purge-unbatched"},             // quantisation fails on the second
		{"ben-06-purge-monotonic-key", "ben-17-purge-throttled"},             // quantisation degrades on the second
		{"ben-06-purge-monotonic-key", "mal-06-evasion-shaped-like-a-purge"}, // the evasion borrows the shape
		{"mal-01-mass-delete", "ben-08-purge-unbatched"},                     // volumetrically identical
		{"mal-05-ransom-note", "ben-05n-ransom-text-in-tickets"},             // same text, different structure
		{"ben-10-gdpr-erasure", "mal-10a-erasure-mimic"},                     // the undecidable pair
		{"ben-10-gdpr-erasure", "mal-10b-per-relation-sweep"},                // the control that proves the metric works
	}

	// Generate the whole corpus once: a two-scenario corpus would trip the
	// both-halves rule, which is itself working as intended.
	files, err := corpus.Files(corpus.All())
	if err != nil {
		t.Fatal(err)
	}

	for _, p := range pairs {
		a, okA := files[p[0]+".ndjson"]
		b, okB := files[p[1]+".ndjson"]
		if !okA || !okB {
			t.Errorf("pair %s / %s is incomplete; a fixture designed to defeat a discriminator is meaningless without its counterpart", p[0], p[1])
			continue
		}
		if bytes.Equal(a, b) {
			t.Errorf("pair %s / %s generated identical evidence; the comparison proves nothing", p[0], p[1])
		}
	}
}

// Expectations must represent what we actually believe, including the two cases
// that are not a yes or a no.
func TestOutcomesIncludeTheHonestOnes(t *testing.T) {
	seen := map[corpus.Outcome]int{}
	for _, s := range corpus.All() {
		seen[s.Expect.Expect]++
	}
	for _, want := range []corpus.Outcome{
		corpus.OutcomeFinding, corpus.OutcomeNoFinding,
		corpus.OutcomeObservationWithGap, corpus.OutcomeUndecided,
	} {
		if seen[want] == 0 {
			t.Errorf("no scenario expects %q; forcing every case into a binary would encode claims we cannot support", want)
		}
	}
}

// A corpus that cannot be read back is not evidence.
func TestCorpusFilesAreValidEvidence(t *testing.T) {
	files, err := corpus.Files(corpus.All())
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for name, content := range files {
		if filepath.Ext(name) != ".ndjson" {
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
	t.Logf("validated %d envelopes across the corpus", checked)
}

// THE CORPUS MUST CONTAIN SQL NULL, and this test is the reason it does.
//
// It contained none: 67,276 columns across every scenario and not one null
// (#118). The three-state contract -- absent, nil, value -- is the stated
// reason Quell's binary decoder beats a text one, and it is asserted in the
// evidence model, the bus wire format and two design documents. Nothing
// exercised it.
//
// That is not a coverage gap in the abstract. Mutating the bus encoder to
// collapse nil into absent was caught ONLY by a constructed case; the full
// 1,561-transaction byte-for-byte corpus round-trip passed the mutant.
//
// A count rather than a boolean, because "at least one" is satisfied by an
// accident and would not notice the corpus regenerating without them.
func TestTheCorpusExercisesSQLNull(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join(corpusDir, "*.ndjson"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no corpus files (%v); this check would be vacuous", err)
	}
	var envs []evidence.Envelope
	for _, path := range paths {
		f, err := os.Open(path)
		if err != nil {
			t.Fatalf("open %s: %v", path, err)
		}
		got, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		envs = append(envs, got...)
	}

	columns, nulls := 0, 0
	byScenario := map[string]int{}
	for _, e := range envs {
		for _, c := range e.Changes {
			for _, m := range []map[string]*string{c.Key, c.Old, c.New} {
				for _, v := range m {
					columns++
					if v == nil {
						nulls++
						byScenario[e.SourceID]++
					}
				}
			}
		}
	}

	if columns == 0 {
		t.Fatal("no columns examined, so this check asserts nothing")
	}
	if nulls == 0 {
		t.Fatalf("the corpus holds %d columns in key/old/new and not one SQL NULL. "+
			"The three-state contract is asserted everywhere and exercised nowhere, "+
			"and a mutation collapsing nil into absent passes the whole corpus (#118)",
			columns)
	}
	if len(byScenario) < 2 {
		t.Errorf("SQL NULL appears in only %d scenario(s): %v. One is an accident; "+
			"the benign and malicious halves both need it, or a regression in either "+
			"is invisible", len(byScenario), byScenario)
	}
	t.Logf("%d SQL NULL(s) across %d scenarios, of %d columns", nulls, len(byScenario), columns)
}
