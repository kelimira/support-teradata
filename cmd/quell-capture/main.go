// Command quell-capture converts recorded test_decoding output into evidence
// envelopes and reports what the real traffic looked like.
//
// MEASUREMENT INSTRUMENT, NOT THE CONNECTOR. See internal/capture.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/kelimira/quell/internal/capture"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
)

func main() {
	source := flag.String("source", "captured-01", "source id to stamp on captured evidence")
	lineage := flag.String("lineage", "1", "lineage to stamp on captured evidence")
	out := flag.String("out", "", "write the envelopes as NDJSON to this path")
	against := flag.String("against", "", "compare the captured features against the authored corpus in this directory")
	flag.Parse()

	envelopes, err := capture.Parse(os.Stdin, *source, *lineage)
	if err != nil {
		fmt.Fprintf(os.Stderr, "quell-capture: %v\n", err)
		os.Exit(1)
	}
	if len(envelopes) == 0 {
		fmt.Fprintln(os.Stderr, "quell-capture: the capture held no committed transactions; a measurement over nothing is not a measurement")
		os.Exit(1)
	}

	// Real traffic that the contract rejects is a finding about the contract,
	// so it is reported rather than filtered.
	invalid := 0
	for i, e := range envelopes {
		if err := e.Validate(); err != nil {
			invalid++
			if invalid <= 5 {
				fmt.Fprintf(os.Stderr, "captured transaction %d does not satisfy the contract: %v\n", i, err)
			}
		}
	}

	if *out != "" {
		f, err := os.Create(*out)
		if err != nil {
			fmt.Fprintf(os.Stderr, "quell-capture: %v\n", err)
			os.Exit(1)
		}
		if err := evidence.WriteNDJSON(f, envelopes); err != nil {
			f.Close()
			fmt.Fprintf(os.Stderr, "quell-capture: %v\n", err)
			os.Exit(1)
		}
		f.Close()
	}

	fmt.Printf("captured %d committed transactions, %d rejected by the contract\n\n", len(envelopes), invalid)
	captured := features.Compute(envelopes, nil)
	fmt.Print(captured.Table())

	// The comparison is the point of capturing at all: a feature value real
	// traffic reaches that no authored fixture reaches means a discriminator
	// tuned on the corpus was tuned on an imagination. Features the capture
	// could not compute, and features whose corpus range spans their whole
	// domain, are reported as such rather than counted as agreement.
	if *against != "" {
		corpusFeatures, err := capture.LoadCorpusFeatures(*against)
		if err != nil {
			fmt.Fprintf(os.Stderr, "quell-capture: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("\nAgainst the authored corpus in %s (%d scenarios):\n\n", *against, len(corpusFeatures))
		fmt.Print(capture.Report(capture.Compare(captured, corpusFeatures), corpusFeatures))
	}

	if invalid > 0 {
		os.Exit(1)
	}
}
