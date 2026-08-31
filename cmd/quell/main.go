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
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/rules"
	"github.com/kelimira/quell/internal/signal"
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
	ledgerPath := flag.String("ledger", "",
		"append accepted evidence to a durable ledger at this path, and judge what it holds")
	limitsPath := flag.String("limits", "",
		"JSON object of {\"schema.table\": max rows removed per window} the customer declared; needs no table size and no learning period")
	signalPath := flag.String("signal", "",
		"also write the finding as a platform signal (SAD 5.3) to this file; silence produces no file")
	counted := flag.Bool("sizes-counted", false,
		"the sizes given to -sizes are exact counts, not estimates; without this a below-threshold all-clear is reported as undecidable")
	// quell-stream can capture a transaction this command then refuses to read:
	// the cap lives in the reader, the capture side has no matching ceiling, and
	// the resulting error asked for an option no flag exposed. A refusal to read
	// evidence that was successfully captured is a coverage gap wearing a parse
	// error, so the ceiling has to be reachable from here.
	maxTxBytes := flag.Int("max-transaction-bytes", evidence.DefaultMaxLineBytes,
		"largest single captured transaction that will be read")
	flag.Parse()

	var envelopes []evidence.Envelope
	var err error
	if *busURL != "" {
		envelopes, err = consumeBus(*busURL, *source, *busIdle)
	} else {
		envelopes, err = evidence.ReadNDJSON(os.Stdin, evidence.WithMaxLineBytes(*maxTxBytes))
	}
	if err != nil {
		fail("reading evidence: %v", err)
	}
	if *ledgerPath != "" {
		envelopes, err = throughTheLedger(*ledgerPath, envelopes)
		if err != nil {
			fail("%v", err)
		}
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
		rules.Config{ProportionThreshold: *threshold, SizesAreCounts: *counted, Limits: readLimits(*limitsPath)}).
		WithObserved(envelopes).
		WithIdentity(*source)

	if *signalPath != "" {
		emitSignal(finding, *signalPath)
	}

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
// emitSignal writes the finding in the platform's signal shape, or writes nothing
// when the verdict is silence.
//
// Nothing is not an error: a detector emitting zero signals for a quiet window is
// the contract (SAD 5.3), and a file that always has content would make "no
// signal" indistinguishable from "the run did not happen".
func emitSignal(f rules.Finding, path string) {
	s, ok := signal.FromFinding(f)
	if !ok {
		// Absence is the signal, so a stale artifact from a previous run is not
		// merely untidy -- a consumer polling a fixed path reads it as current
		// and cannot tell "nothing this run" from "the last run's alert". Remove
		// it. A path that never held one is not an error.
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			fail("clearing stale signal at %s: %v", path, err)
		}
		return
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		fail("encoding signal: %v", err)
	}
	b = append(b, '\n')
	// A file, never stdout: the report already owns stdout, and two documents on
	// one stream is a parse error waiting for whoever consumes this.
	if err := os.WriteFile(path, b, 0o644); err != nil {
		fail("writing signal to %s: %v", path, err)
	}
}

// readLimits reads the customer's declared ceilings. Same file shape as -sizes and
// a different meaning: a size is a denominator we sampled, a limit is a number the
// customer chose. They are kept apart so that neither file can be passed as the
// other and quietly produce a verdict about the wrong thing.
func readLimits(path string) map[string]int {
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fail("reading declared limits: %v", err)
	}
	var out map[string]int
	if err := json.Unmarshal(b, &out); err != nil {
		fail("declared limits in %s: %v", path, err)
	}
	if len(out) == 0 {
		fail("declared limits in %s are empty; a file that declares no limit is worse than none, because it looks like one", path)
	}
	for rel, n := range out {
		if n < 0 {
			fail("declared limit for %s is %d; a limit is a count of rows and cannot be negative", rel, n)
		}
	}
	return out
}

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

// throughTheLedger stores the evidence durably and returns what the ledger
// holds, which is what the verdict is then computed from.
//
// READ BACK RATHER THAN PASSED THROUGH, and that is the whole point. A finding
// computed from a buffer says "this is what I saw"; a finding computed from the
// ledger says "this is what is on the record" -- and the record is a file
// somebody can read months later without this program. For a product whose
// claim is an auditable account of what was destroyed, those are different
// sentences.
//
// It also makes the architecture diagram true. `docs/design/integration.md` §12
// puts the ledger between the source and the features, and until now cmd/quell
// went straight from evidence to features, so the durable record was a library
// with no caller on the path anybody runs.
//
// Redelivered transactions collapse here rather than being counted twice: the
// ledger is keyed on the logical id, so feeding the same capture twice produces
// one verdict over one set of transactions.
func throughTheLedger(path string, envelopes []evidence.Envelope) ([]evidence.Envelope, error) {
	led, err := ledger.OpenFile(path)
	if err != nil {
		return nil, err
	}
	defer led.Close()

	ctx := context.Background()

	// Streams in the order they first appear, so the evidence comes back in the
	// order it arrived rather than in map order.
	type stream struct{ source, lineage string }
	var order []stream
	seen := map[stream]bool{}

	// THE WINDOW, not the whole record.
	//
	// The ledger accumulates across runs -- that is what durable means -- so
	// reading it back wholesale judges every window at once. Measured in the
	// demo: beat 3 evaluated beat 2's 287 benign transactions together with the
	// destructive one, called a reload an explanation for part of it, and
	// dropped the finding from HIGH to MEDIUM. A verdict is about a window; the
	// record is about everything.
	//
	// So the ledger is asked for these transactions specifically. Each envelope
	// returned is still the one the ledger holds rather than the one in hand,
	// which is the property worth having: the verdict is computed from what was
	// durably stored, and a transaction the ledger somehow lost would go
	// missing from the verdict rather than be quietly judged from memory.
	window := map[string]bool{}

	for _, e := range envelopes {
		if _, err := led.Accept(ctx, e); err != nil {
			return nil, fmt.Errorf("accepting %s: %w", e.LogicalID(), err)
		}
		window[e.LogicalID()] = true
		k := stream{e.SourceID, e.Lineage}
		if !seen[k] {
			seen[k] = true
			order = append(order, k)
		}
	}

	var out []evidence.Envelope
	for _, k := range order {
		held, err := led.Since(ctx, k.source, k.lineage, evidence.Position{}, 0)
		if err != nil {
			return nil, fmt.Errorf("reading the ledger back: %w", err)
		}
		for _, e := range held {
			if window[e.LogicalID()] {
				out = append(out, e)
			}
		}
	}

	if len(out) != len(window) {
		// The ledger accepted them and did not hand them all back. That is the
		// failure this component exists to make impossible, so it is an error
		// rather than a shorter verdict.
		return nil, fmt.Errorf("the ledger accepted %d transaction(s) and returned %d; "+
			"a verdict over the difference would be a measurement of what survived",
			len(window), len(out))
	}

	fmt.Fprintf(os.Stderr, "ledger: %d transaction(s) on the record at %s\n", led.Len(), path)
	return out, nil
}
