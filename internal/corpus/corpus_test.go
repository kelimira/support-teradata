package corpus_test

import (
	"bytes"
	"context"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/replay"
	"github.com/kelimira/quell/internal/source/fixture"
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
