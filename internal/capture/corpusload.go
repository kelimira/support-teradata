package capture

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
)

// LoadCorpusFeatures computes the feature set of every authored scenario on
// disk, using each scenario's declared table sizes as denominators.
//
// It refuses an empty directory rather than returning an empty map. A
// comparison against nothing would report that no captured feature falls
// outside the authored range, which is true and worthless — the same vacuous
// pass a gate produces when it inspects nothing.
func LoadCorpusFeatures(dir string) (map[string]features.Set, error) {
	manifest, err := corpus.LoadManifest(dir)
	if err != nil {
		return nil, fmt.Errorf("corpus manifest: %w", err)
	}
	tables := map[string]map[string]int{}
	for _, e := range manifest.Scenarios {
		tables[e.ScenarioID] = e.Tables
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	out := map[string]features.Set{}
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".ndjson" {
			continue
		}
		id := strings.TrimSuffix(e.Name(), ".ndjson")
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		envelopes, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		out[id] = features.Compute(envelopes, tables[id])
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no scenarios in %s; a comparison against an empty corpus reports agreement it did not establish", dir)
	}

	// A partial corpus is the more dangerous case than an empty one, because it
	// still produces a confident-looking report. Measured: a directory holding
	// the full manifest and one scenario file yields four OUTSIDE verdicts and
	// exit 0. The manifest states how many scenarios there should be, so the
	// mismatch is checkable rather than invisible.
	if want := len(manifest.Scenarios); want != len(out) {
		return nil, fmt.Errorf("corpus in %s has %d scenario files but its manifest lists %d; "+
			"comparing against a partial corpus reports differences that are artefacts of the missing scenarios", dir, len(out), want)
	}
	return out, nil
}
