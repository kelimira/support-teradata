// Command quell-capture converts recorded test_decoding output into evidence
// envelopes and reports what the real traffic looked like.
//
// MEASUREMENT INSTRUMENT, NOT THE CONNECTOR. See internal/capture.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/elastio/database-monitoring-agent/internal/capture"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

func main() {
	source := flag.String("source", "captured-01", "source id to stamp on captured evidence")
	lineage := flag.String("lineage", "1", "lineage to stamp on captured evidence")
	out := flag.String("out", "", "write the envelopes as NDJSON to this path; \"-\" means stdout, which pipes into quell")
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

	// "-" means stdout, so the two commands compose:
	//
	//   capture-stream.sh ... | quell-capture -out - | quell -sizes sizes.json
	//
	// When it does, the human-readable half moves to stderr. Mixing a report into
	// a stream a machine is reading is how a pipeline silently ingests a table
	// header as evidence.
	//
	// quell deliberately does NOT learn to read the capture format itself.
	// internal/capture is a measurement instrument built on the textual
	// test_decoding plugin and intended to be deleted at M3; teaching the product
	// to depend on it would outlive the instrument.
	report := os.Stdout
	if *out == "-" {
		report = os.Stderr
		if err := evidence.WriteNDJSON(os.Stdout, envelopes); err != nil {
			fmt.Fprintf(os.Stderr, "quell-capture: %v\n", err)
			os.Exit(1)
		}
	} else if *out != "" {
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

	fmt.Fprintf(report, "captured %d committed transactions, %d rejected by the contract\n\n", len(envelopes), invalid)
	captured := features.Compute(envelopes, nil)
	fmt.Fprint(report, captured.Table())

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
		fmt.Fprintf(report, "\nAgainst the authored corpus in %s (%d scenarios):\n\n", *against, len(corpusFeatures))
		fmt.Fprint(report, capture.Report(capture.Compare(captured, corpusFeatures), corpusFeatures))
	}

	if invalid > 0 {
		os.Exit(1)
	}
}
