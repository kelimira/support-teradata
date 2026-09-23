package capture

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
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
	// Checked by identity, not by count. A count matches when one scenario has
	// been renamed and another left behind, and that corpus loads clean while
	// silently changing a published range: removing ben-17-purge-throttled and
	// adding a stray file kept the count at 23 and moved modal_share's minimum
	// from 0.111 to 0.167. A renamed file also misses `tables[id]`, dropping
	// proportion from 20 admissible scenarios to 19 with no error.
	var missing, unexpected []string
	listed := map[string]bool{}
	for _, e := range manifest.Scenarios {
		listed[e.ScenarioID] = true
		if _, ok := out[e.ScenarioID]; !ok {
			missing = append(missing, e.ScenarioID)
		}
	}
	for id := range out {
		if !listed[id] {
			unexpected = append(unexpected, id)
		}
	}
	if len(missing) > 0 || len(unexpected) > 0 {
		sort.Strings(missing)
		sort.Strings(unexpected)
		return nil, fmt.Errorf("corpus in %s does not match its manifest (missing: %v, not listed: %v); "+
			"comparing against it reports differences that are artefacts of which scenarios are present", dir, missing, unexpected)
	}
	return out, nil
}
