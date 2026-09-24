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
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/source/dbwatch"

	"github.com/elastio/database-monitoring-agent/internal/enrich"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/signal"
)

func main() {
	source := flag.String("source", "",
		"assert which source the evidence must come from; derived from the evidence when "+
			"absent. Required with -bus, where it also names the stream to read")
	sizesPath := flag.String("sizes", "", "JSON object of {\"schema.table\": rows} sampled BEFORE the window")
	afterPath := flag.String("sizes-after", "", "JSON object of table sizes sampled AFTER the window; enables reporting destruction the stream could not witness")
	asJSON := flag.Bool("json", false, "emit the finding as JSON instead of a report")
	busURL := flag.String("bus", "", "redis URL to consume evidence from, instead of reading NDJSON on stdin")
	busIdle := flag.Duration("bus-idle", 2*time.Second,
		"stop consuming once the bus has been quiet this long; on the bus path this is what closes the window")
	threshold := flag.Float64("proportion-threshold", rules.DefaultConfig().ProportionThreshold,
		"proportion of a relation at or above which destruction is reported")
	ledgerPath := flag.String("ledger", "",
		"append accepted evidence to a durable ledger at this path, and judge what it holds")
	limitsPath := flag.String("limits", "",
		`JSON of what the customer allows each table per window: `+
			`{"qw.invoices": {"deleted": 500, "rewritten": 400}, "qw.exports": {"copied": 100}}. `+
			`A kind left out is not declared, and its detector reports UNDECIDABLE rather than guess. `+
			`A bare number still reads as "deleted". Needs no table size and no learning period. `+
			`Per WINDOW, and a window is what one run judges: the whole input, or with -bus everything `+
			`until the stream has been quiet for -bus-idle`)
	encryptionPath := flag.String("encryption", "",
		"JSON verdicts from a content analyser, as produced by quell-classify and answered by the "+
			"analyser: [{\"relation\":..,\"column\":..,\"classification\":\"ENCRYPTED\"}]. Encrypted values "+
			"RAISE a finding whatever ceiling was declared; a verdict of anything else changes nothing, "+
			"because \"not encrypted\" is not evidence that a window was harmless")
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

	// THE SOURCE IS READ FROM THE EVIDENCE, and -source asserts it. It was a
	// string the operator typed, stamped on every finding's identity
	// unchecked: a ledger holding two databases was judged as one under
	// whichever name was passed, and a finding could name a database it was
	// not about. Nothing in the record would have shown either.
	sourceID, err := oneSource(envelopes, *source)
	if err != nil {
		fail("%v", err)
	}
	closedBy := windowClosedBy(*busURL != "", *busIdle)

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

	delLim, rwLim, cpLim := readLimits(*limitsPath)
	encrypted := readEncryption(*encryptionPath)
	cfg := rules.Config{
		ProportionThreshold: *threshold,
		SizesAreCounts:      *counted,
		Limits:              delLim,
		RewriteLimits:       rwLim,
		CopyLimits:          cpLim,
		Encrypted:           encrypted,
	}

	finding := rules.EvaluateWithEnrichment(f, collapses, cfg).
		WithObserved(envelopes).
		WithIdentity(sourceID)
	finding.WindowClosedBy = closedBy

	// EVERY DETECTOR RUNS ON EVERY WINDOW.
	//
	// Both ask a different question about the same evidence -- what left, and
	// what was rewritten in place -- and encryption in place deletes nothing, so
	// the deletion detector is blind to it by construction. Running only the
	// first meant a window containing nothing but in-place encryption produced
	// "no destruction", which is the failure a second detector exists to fix.
	overwrite := rules.EvaluateOverwrite(f, cfg).
		WithObserved(envelopes).
		WithIdentity(sourceID)
	overwrite.WindowClosedBy = closedBy

	// The third: rows copied INTO a relation. A different question again --
	// what arrived, rather than what left or what changed.
	copied := rules.EvaluateCopy(f, cfg).WithIdentity(sourceID)
	copied.WindowClosedBy = closedBy

	if *signalPath != "" {
		emitSignal(finding, *signalPath)
		// A second detector is a second signal, written beside the first rather
		// than instead of it: one file per detector, because a consumer polling
		// a path must not have two detectors overwrite each other.
		//
		// UNCONDITIONALLY, because emitSignal is also what CLEARS a stale
		// artifact. Calling it only when this detector had something to say
		// left the previous run's overwrite alert standing on a quiet run --
		// the same defect already fixed for the first detector, reintroduced
		// for the second by making the call conditional.
		emitSignal(overwrite, overwriteSignalPath(*signalPath))
		emitSignal(copied, detectorSignalPath(*signalPath, "copy"))
	}

	if *asJSON {
		// NDJSON: one compact document per line, one per detector.
		//
		// Two indented documents concatenated is not JSON, and that is what two
		// detectors produced. NDJSON is valid, is already this repository's
		// format for evidence, and stays readable by a consumer that decodes a
		// single value -- json.Decoder reads the first and stops, which is what
		// the dashboard did before there was a second detector.
		enc := json.NewEncoder(os.Stdout)
		if err := enc.Encode(finding); err != nil {
			fail("%v", err)
		}
		if overwrite.Verdict != rules.VerdictNoDestruction {
			if err := enc.Encode(overwrite); err != nil {
				fail("%v", err)
			}
		}
		if copied.Verdict != rules.VerdictNoDestruction {
			if err := enc.Encode(copied); err != nil {
				fail("%v", err)
			}
		}
	} else {
		fmt.Print(rules.Report(finding))
		// Printed only when it has something to say. A detector that reports
		// "nothing rewritten" on every window trains a reader to skip the
		// section it will one day need to read.
		if overwrite.Verdict != rules.VerdictNoDestruction {
			fmt.Print("\n" + rules.Report(overwrite))
		}
		if copied.Verdict != rules.VerdictNoDestruction {
			fmt.Print("\n" + rules.Report(copied))
		}
	}

	// Exit status carries the verdict, so a CI job or a cron can act on it
	// without parsing. Deliberately NOT "nonzero means error": an undecidable
	// verdict and a crash are different things and must not share a code.
	// BOTH detectors decide the status, because a cron reads one number.
	//
	// It read only the deletion verdict, so a window containing nothing but
	// in-place encryption exited 0 -- "nothing to look at" -- while printing a
	// HIGH finding. A second detector that cannot move the exit status is a
	// second detector the automation cannot see.
	switch {
	case finding.Verdict == rules.VerdictFinding,
		overwrite.Verdict == rules.VerdictFinding,
		copied.Verdict == rules.VerdictFinding:
		os.Exit(2)
	case finding.Verdict == rules.VerdictObservationWithGap,
		finding.Verdict == rules.VerdictUndecidable,
		overwrite.Verdict == rules.VerdictUndecidable,
		copied.Verdict == rules.VerdictUndecidable,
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
	var s *signal.Signal
	if sg, ok := signal.FromFinding(f); ok {
		s = &sg
	}
	// Absence is the signal, so a stale artifact from a previous run is not
	// merely untidy -- a consumer polling a fixed path reads it as current and
	// cannot tell "nothing this run" from "the last run's alert". signal.Write
	// removes it, and is the one writer for every command that emits one.
	if err := signal.Write(path, s); err != nil {
		fail("%v", err)
	}
}

// readLimits reads the customer's declared ceilings. Same file shape as -sizes and
// a different meaning: a size is a denominator we sampled, a limit is a number the
// customer chose. They are kept apart so that neither file can be passed as the
// other and quietly produce a verdict about the wrong thing.
// declared is what the customer allows one table per window, by kind. A kind
// left out is NOT declared -- its detector reports UNDECIDABLE rather than
// guess -- so these are pointers: zero is a real ceiling ("this table should
// never take a bulk load"), and absence has to be told apart from it.
type declared struct {
	Deleted   *int `json:"deleted"`
	Rewritten *int `json:"rewritten"`
	Copied    *int `json:"copied"`
}

// readLimits reads the one file that declares every ceiling and splits it into
// the per-detector maps rules.Config takes. Three flags and three files used to
// carry these, and the demo once published a board that disagreed with its own
// terminal because one of its runs had been handed two of the three.
//
// A table is either {"deleted": N, "rewritten": N, "copied": N} with any subset
// of the kinds, or -- the older form, still read -- a bare N meaning deleted.
// An unknown kind is an error rather than a silent nothing: "rewriten" would
// otherwise declare no ceiling and the detector would report UNDECIDABLE,
// which reads as a gap in the evidence rather than a typo in the file.
func readLimits(path string) (deleted, rewritten, copied map[string]int) {
	if path == "" {
		return nil, nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fail("reading declared limits: %v", err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		fail("declared limits in %s: %v", path, err)
	}
	if len(raw) == 0 {
		fail("declared limits in %s are empty; a file that declares no limit is worse than none, because it looks like one", path)
	}
	deleted, rewritten, copied = map[string]int{}, map[string]int{}, map[string]int{}
	for rel, v := range raw {
		var n int
		if json.Unmarshal(v, &n) == nil {
			deleted[rel] = n
			continue
		}
		var d declared
		dec := json.NewDecoder(bytes.NewReader(v))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&d); err != nil {
			fail("declared limits for %s in %s: %v; a table is {\"deleted\": N, \"rewritten\": N, \"copied\": N} with any subset of the three", rel, path, err)
		}
		if d.Deleted == nil && d.Rewritten == nil && d.Copied == nil {
			fail("declared limits for %s in %s declare nothing", rel, path)
		}
		if d.Deleted != nil {
			deleted[rel] = *d.Deleted
		}
		if d.Rewritten != nil {
			rewritten[rel] = *d.Rewritten
		}
		if d.Copied != nil {
			copied[rel] = *d.Copied
		}
	}
	for kind, m := range map[string]map[string]int{"deleted": deleted, "rewritten": rewritten, "copied": copied} {
		for rel, n := range m {
			if n < 0 {
				fail("declared %s limit for %s is %d; a limit is a count of rows and cannot be negative", kind, rel, n)
			}
		}
	}
	// A kind nobody declared is nil, as it was when it had its own flag: the
	// detectors read absence, and an empty map is absence wearing a value.
	if len(deleted) == 0 {
		deleted = nil
	}
	if len(rewritten) == 0 {
		rewritten = nil
	}
	if len(copied) == 0 {
		copied = nil
	}
	return deleted, rewritten, copied
}

// windowClosedBy is the window contract, stated on every finding. A ceiling
// is rows per window; this is the window. The direct path judges the whole
// input, so the operator's cadence is the window. The bus path judges
// everything until the stream has been quiet for idle. Splitting by
// commit-time gaps was measured and rejected -- it erased two authored
// detections and gained a false positive -- so there is no third rule until
// one clears that bar.
func windowClosedBy(bus bool, idle time.Duration) string {
	if bus {
		return "idle " + idle.String()
	}
	return "end of input"
}

// readEncryption reads a content analyser's verdicts.
//
// ONLY "ENCRYPTED" IS CARRIED FORWARD. The other verdicts -- not encrypted,
// inconclusive, not enough data -- are recorded in the file the analyser
// produced and stop there, because none of them can change what Quell reports:
// a verdict may raise a finding and may never withhold one. Reading them here
// would create a path for "the analyser said no" to become "so this is fine",
// which is the one thing this integration must not be able to do.
func readEncryption(path string) []rules.EncryptedColumn {
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fail("reading encryption verdicts: %v", err)
	}
	var raw []struct {
		Relation       string `json:"relation"`
		Column         string `json:"column"`
		Rows           int    `json:"rows"`
		Sampled        bool   `json:"sampled"`
		Classification string `json:"classification"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		fail("encryption verdicts in %s: %v", path, err)
	}
	var out []rules.EncryptedColumn
	for _, v := range raw {
		if !strings.EqualFold(v.Classification, "ENCRYPTED") {
			continue
		}
		if v.Relation == "" || v.Column == "" {
			fail("encryption verdicts in %s: a verdict names no relation or column", path)
		}
		out = append(out, rules.EncryptedColumn{
			Relation: v.Relation, Column: v.Column, Rows: v.Rows, Sampled: v.Sampled,
		})
	}
	return out
}

// oneSource is the source every envelope carries. A window is a claim about
// one database, and a finding judged over two would name one of them and be
// about neither -- so evidence from more than one source is refused, not
// merged. An asserted -source must match what the evidence says; it cannot
// rename it.
func oneSource(envelopes []evidence.Envelope, asserted string) (string, error) {
	got := envelopes[0].SourceID
	for _, e := range envelopes[1:] {
		if e.SourceID != got {
			return "", fmt.Errorf("evidence from two sources, %q and %q: a window is a claim "+
				"about one database, and this input holds two", got, e.SourceID)
		}
	}
	if asserted != "" && asserted != got {
		return "", fmt.Errorf("-source %q, but the evidence is from %q: the flag asserts "+
			"the source, it does not rename it", asserted, got)
	}
	return got, nil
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
		if co := e.CountsOnly; co != nil {
			for _, r := range co.Relations {
				if r.Deleted > 0 {
					out[r.Relation()] += int64(r.Deleted)
				}
				if r.Truncated > 0 {
					truncated[r.Relation()] = true
				}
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

// overwriteSignalPath puts the second detector's signal beside the first.
//
// "signal.json" becomes "signal.overwrite.json". A single path shared by two
// detectors would have the last one written win, which is a silent loss of
// whichever finding came first.
func overwriteSignalPath(path string) string { return detectorSignalPath(path, "overwrite") }

// detectorSignalPath puts a detector's signal beside the first.
//
// "signal.json" becomes "signal.overwrite.json", "signal.copy.json". A single
// path shared by several detectors would have the last one written win, which
// is a silent loss of whichever finding came first.
func detectorSignalPath(path, name string) string {
	ext := filepath.Ext(path)
	return strings.TrimSuffix(path, ext) + "." + name + ext
}
