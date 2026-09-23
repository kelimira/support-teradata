// Command quell-separation reports what the corpus scenarios look like, and
// whether the pairs the product hypothesis rests on differ at all.
//
// It contains no thresholds and reaches no verdicts. The question at this stage
// is whether a signal exists, not whether a line can be drawn through it.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

func main() {
	dir := flag.String("corpus", "testdata/corpus", "directory holding the generated corpus")
	flag.Parse()

	if err := run(*dir); err != nil {
		fmt.Fprintf(os.Stderr, "quell-separation: %v\n", err)
		os.Exit(1)
	}
}

func run(dir string) error {
	sets, err := load(dir)
	if err != nil {
		return err
	}
	if len(sets) == 0 {
		return fmt.Errorf("no scenarios under %s; a report over nothing is not a report", dir)
	}

	ids := make([]string, 0, len(sets))
	for id := range sets {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	fmt.Printf("SCENARIOS (%d)\n\n", len(ids))
	for _, id := range ids {
		fmt.Printf("%s\n%s\n", id, sets[id].Table())
	}

	fmt.Printf("RISKY PAIRS (%d)\n\n", len(features.RiskyPairs))
	inseparable := 0
	for _, p := range features.RiskyPairs {
		a, okA := sets[p.A]
		b, okB := sets[p.B]
		if !okA || !okB {
			fmt.Printf("  %s vs %s\n    INCOMPLETE: a scenario is missing\n\n", p.A, p.B)
			inseparable++
			continue
		}

		sep := features.Separate(a, b, p)
		status := "SEPARATES"
		if !sep.Separates {
			status = "IDENTICAL"
			inseparable++
		}
		fmt.Printf("  %s\n  vs %s\n    %s\n    %s\n", p.A, p.B, p.Why, status)
		// Print every difference. The previous version showed four and hid the
		// rest, and after proportion was added it ranked sixth — so the report
		// cited as evidence for a finding did not display the feature that
		// finding rested on. Truncating an artifact by rank is how the thing
		// you were not looking at stays unseen.
		for _, d := range sep.Differences {
			if d.AgainstZero {
				fmt.Printf("      %-22s %s vs %s  (against zero)\n", d.Feature, d.A, d.B)
			} else if d.Ratio > 0 {
				fmt.Printf("      %-22s %s vs %s  (%.2gx)\n", d.Feature, d.A, d.B, d.Ratio)
			} else {
				fmt.Printf("      %-22s %s vs %s\n", d.Feature, d.A, d.B)
			}
		}
		fmt.Println()
	}

	if inseparable > 0 {
		// Not an error. An inseparable pair is a result about the product
		// hypothesis, and reporting it as a failure would invite someone to
		// tune it away rather than think about it.
		fmt.Printf("%d of %d risky pairs did not separate on any feature.\n", inseparable, len(features.RiskyPairs))
	}
	return nil
}

func load(dir string) (map[string]features.Set, error) {
	// The manifest has carried table sizes since the corpus was generated and
	// nothing read them, which left proportion — the primary signal — out of
	// every measurement made from this report.
	manifest, err := corpus.LoadManifest(dir)
	if err != nil {
		return nil, fmt.Errorf("reading table sizes: %w", err)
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
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			return nil, err
		}
		envelopes, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		id := e.Name()[:len(e.Name())-len(".ndjson")]
		out[id] = features.Compute(envelopes, tables[id])
	}
	return out, nil
}
