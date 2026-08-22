// Command quell runs the pipeline over recorded evidence and reports what it
// found.
//
// This is the product's output surface: envelopes in, a finding out, as JSON for
// a machine or a report for a person. The design's §2 table says the MVP output
// is "JSON plus a CLI report" and nothing emitted a finding at all until this
// existed — the rule stage was exercised only by its own tests.
//
// It reads recorded evidence rather than a live database on purpose. M1 and M2
// need no connection, and keeping the decision path free of one means the whole
// product is reproducible from a file: the same NDJSON in gives the same finding
// id out, which is what makes a finding defensible months later.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/kelimira/quell/internal/bus"
	"github.com/kelimira/quell/internal/source/dbwatch"

	"github.com/kelimira/quell/internal/enrich"
	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/features"
	"github.com/kelimira/quell/internal/rules"
)

func main() {
	source := flag.String("source", "", "source id to stamp on the finding")
	sizesPath := flag.String("sizes", "", "JSON object of {\"schema.table\": rows} sampled BEFORE the window")
	afterPath := flag.String("sizes-after", "", "JSON object of table sizes sampled AFTER the window; enables reporting destruction the stream could not witness")
	asJSON := flag.Bool("json", false, "emit the finding as JSON instead of a report")
	busURL := flag.String("bus", "", "redis URL to consume evidence from, instead of reading NDJSON on stdin")
	busIdle := flag.Duration("bus-idle", 2*time.Second, "stop consuming once the bus has been quiet this long")
	threshold := flag.Float64("proportion-threshold", rules.DefaultConfig().ProportionThreshold,
		"proportion of a relation at or above which destruction is reported")
	counted := flag.Bool("sizes-counted", false,
		"the sizes given to -sizes are exact counts, not estimates; without this a below-threshold all-clear is reported as undecidable")
	flag.Parse()

	var envelopes []evidence.Envelope
	var err error
	if *busURL != "" {
		envelopes, err = consumeBus(*busURL, *source, *busIdle)
	} else {
		envelopes, err = evidence.ReadNDJSON(os.Stdin)
	}
	if err != nil {
		fail("reading evidence: %v", err)
	}
	if len(envelopes) == 0 {
		// Not an error to report as "nothing happened": a run over no evidence
		// establishes nothing, and saying "no finding" would be a claim.
		fail("the input held no transactions; a verdict over nothing is not a verdict")
	}

	sizes := readSizes(*sizesPath)
	f := features.Compute(envelopes, sizes)

	var collapses []enrich.Delta
	if *afterPath != "" {
		if sizes == nil {
			fail("-sizes-after needs -sizes: a collapse is a comparison, and there is nothing to compare against")
		}
		collapses = enrich.Collapses(enrich.Compare(
			snapshot(sizes, 1), snapshot(readSizes(*afterPath), 2), removedPerRelation(envelopes, sizes)))
	}

	finding := rules.EvaluateWithEnrichment(f, collapses,
		rules.Config{ProportionThreshold: *threshold, SizesAreCounts: *counted}).
		WithObserved(envelopes).
		WithIdentity(*source)

	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(finding); err != nil {
			fail("%v", err)
		}
	} else {
		fmt.Print(rules.Report(finding))
	}

	// Exit status carries the verdict, so a CI job or a cron can act on it
	// without parsing. Deliberately NOT "nonzero means error": an undecidable
	// verdict and a crash are different things and must not share a code.
	switch {
	case finding.Verdict == rules.VerdictFinding:
		os.Exit(2)
	case finding.Verdict == rules.VerdictObservationWithGap,
		finding.Verdict == rules.VerdictUndecidable,
		// A gap is worth a human's attention WHATEVER the destruction verdict.
		// Exiting 0 on a window whose tables lost thousands of rows to something
		// the stream could not witness tells a cron there is nothing to look at.
		len(finding.Gaps) > 0:
		os.Exit(3)
	}
}

// readSizes loads a table-size map, refusing an unreadable one rather than
// proceeding with no denominator. Silently continuing would turn every
// proportion into "unknown" and look like a property of the data.
func readSizes(path string) map[string]int {
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fail("reading table sizes: %v", err)
	}
	var out map[string]int
	if err := json.Unmarshal(b, &out); err != nil {
		fail("table sizes in %s: %v", path, err)
	}
	if len(out) == 0 {
		fail("table sizes in %s are empty; a file that supplies no denominator is worse than none, because it looks like one", path)
	}
	return out
}

func snapshot(sizes map[string]int, seq int64) enrich.Snapshot {
	rows := make(map[string]int64, len(sizes))
	for rel, n := range sizes {
		rows[rel] = int64(n)
	}
	return enrich.Snapshot{Rows: rows, Sequence: seq}
}

// removedPerRelation counts what the stream actually said was removed.
//
// A truncate carries no row count in the replication stream, so the relation's
// before-size stands in: a truncate removes everything. Passing zero instead
// would make a fully explained truncate-and-reload look like a silent collapse,
// which is the one conclusion this whole path exists to avoid drawing wrongly.
func removedPerRelation(envelopes []evidence.Envelope, before map[string]int) map[string]int64 {
	out := map[string]int64{}
	truncated := map[string]bool{}
	for _, e := range envelopes {
		for _, c := range e.Changes {
			rel := c.Schema + "." + c.Table
			switch c.Operation {
			case evidence.OpDelete:
				out[rel]++
			case evidence.OpTruncate:
				truncated[rel] = true
			}
		}
	}
	for rel := range truncated {
		if n, ok := before[rel]; ok {
			out[rel] = int64(n)
		}
	}
	return out
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell: "+format+"\n", args...)
	os.Exit(1)
}

// consumeBus reads committed transactions from the event bus until it goes
// quiet, and says plainly when what it read was not whole.
func consumeBus(url, sourceID string, idle time.Duration) ([]evidence.Envelope, error) {
	if sourceID == "" {
		return nil, fmt.Errorf("-bus needs -source: it names the stream to read")
	}

	transport, err := bus.NewRedis(bus.RedisOptions{URL: url, SourceDBID: sourceID})
	if err != nil {
		return nil, err
	}
	defer transport.Close()

	ctx := context.Background()
	if err := transport.Ping(ctx); err != nil {
		return nil, err
	}

	got, err := dbwatch.CollectUntilIdle(ctx, transport, sourceID, idle)
	if err != nil {
		return nil, err
	}

	// Reported here rather than swallowed. A verdict computed over
	// transactions that did not all arrive is a measurement of what remained,
	// and the reader has to be told before acting on the number.
	if got.Refused > 0 {
		fmt.Fprintf(os.Stderr,
			"quell: %d transaction(s) did not arrive whole and were refused; "+
				"this verdict is computed over what remained\n", got.Refused)
	}
	if got.Disordered > 0 {
		fmt.Fprintf(os.Stderr,
			"quell: %d transaction(s) arrived out of commit order; "+
				"more than one producer is publishing to this stream\n", got.Disordered)
	}
	if got.Incomplete {
		// "No transactions" over a stream that delivered thousands of rows is
		// true and useless: it reads as an empty stream rather than as one read
		// from partway through.
		fmt.Fprintf(os.Stderr,
			"quell: consumed %d event(s) and completed no transaction; they arrived "+
				"without a beginning, which means the stream was read from partway "+
				"through or trimmed ahead of the reader\n", got.Events)
	}

	return got.Envelopes, nil
}
