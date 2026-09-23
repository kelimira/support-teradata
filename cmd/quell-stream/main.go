// Command quell-stream reads committed transactions from a live PostgreSQL and
// writes them as evidence.
//
// THIS IS THE CONNECTOR. cmd/tools/quell-capture says of itself "MEASUREMENT
// INSTRUMENT, NOT THE CONNECTOR" -- it parses recorded `test_decoding` text,
// which is a text format that cannot distinguish an absent column from a NULL
// one and which the demo was using as its source of evidence. This uses
// internal/replication and internal/pgoutput: the binary protocol, the
// relation's own key flags, and the three-state contract intact.
//
// docs/design/integration.md §12 draws a CDC connector layer feeding the rest
// of the system. Until this existed the drawn box was occupied by a measurement
// instrument, and the difference is not cosmetic: §12.5.1 measured a text
// decoder keeping one column of four on an ordinary table.
//
// # It never creates or drops a slot
//
// A slot is what holds write-ahead log on the server, so creating one is an
// operational act with a disk-space consequence and dropping one destroys the
// client's place in the stream. Both belong to whoever runs the database.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/replication"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	qsignal "github.com/elastio/database-monitoring-agent/internal/signal"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/supervisor"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("QUELL_PG_DSN"), "PostgreSQL connection string; defaults to $QUELL_PG_DSN")
	slot := flag.String("slot", "", "an existing logical replication slot using the pgoutput plugin")
	publication := flag.String("publication", "", "the publication whose tables are streamed")
	sourceID := flag.String("source", "quell", "source id to stamp on the evidence")
	lineage := flag.String("lineage", "1", "lineage to stamp on the evidence")
	out := flag.String("out", "-", `write NDJSON here; "-" means stdout`)
	idle := flag.Duration("idle", 2*time.Second, "stop once the stream has been quiet this long")
	attempts := flag.Int("attempts", 5,
		"give up after this many consecutive connection failures; 0 never gives up -- and then a lost "+
			"or missing slot is retried without end and the coverage-gap signal, which is written when "+
			"the stream ends, is never written (docs/design/integration.md 12.2.1)")
	ledgerPath := flag.String("ledger", "",
		"durable ledger to accept evidence into before acknowledging the replication position")
	quiet := flag.Bool("quiet", false, "stream without reporting progress")
	signalPath := flag.String("signal", "",
		"write a coverage-gap signal (SAD 5.3) here when the slot is lost or gone, and remove it "+
			"when the slot is healthy; absence means no gap")
	flag.Parse()

	switch {
	case *dsn == "":
		fail("no -dsn and no QUELL_PG_DSN")
	case *slot == "":
		fail("-slot is required; this command never creates one, because a slot holds write-ahead log on the server")
	case *publication == "":
		fail("-publication is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// CONNECT PER ATTEMPT, not once.
	//
	// A reconnect exists precisely because the previous connection is
	// unusable, so handing the supervisor a connection it is holding would
	// make every retry fail the same way. This closure is called again for
	// each attempt and must produce a fresh one.
	connect := func(c context.Context) (source.Source, error) {
		conn, err := replication.Connect(c, replication.Options{
			ConnString:  *dsn,
			Slot:        *slot,
			Publication: *publication,
		})
		if err != nil {
			return nil, err
		}
		return pgoutput.NewSource(*sourceID, *lineage, conn), nil
	}

	if *ledgerPath == "" {
		fail("-ledger is required; a source may only acknowledge a position whose " +
			"evidence is durably accepted, and without a ledger there is nowhere to accept it")
	}
	led, err := ledger.OpenFile(*ledgerPath)
	if err != nil {
		fail("%v", err)
	}
	defer led.Close()

	envelopes, err := stream(ctx, connect, led, *idle, *sourceID, *lineage, *attempts)
	if err != nil {
		// Look at retention BEFORE giving up. A capture that never started is
		// precisely when coverage is most in doubt, and a missing or lost slot
		// fails during START_REPLICATION -- so the old order guaranteed that the
		// one report written to explain a vanished slot could not be reached by
		// the failure a vanished slot causes.
		reportRetention(ctx, *dsn, *slot, *sourceID, *lineage, *signalPath, led)
		fail("%v", err)
	}
	w := os.Stdout
	if *out != "-" {
		f, err := os.Create(*out)
		if err != nil {
			fail("creating %s: %v", *out, err)
		}
		defer f.Close()
		w = f
	}
	if err := evidence.WriteNDJSON(w, envelopes); err != nil {
		fail("writing evidence: %v", err)
	}

	if !*quiet {
		changes := 0
		for _, e := range envelopes {
			changes += len(e.Changes)
		}
		fmt.Fprintf(os.Stderr, "streamed %d committed transaction(s), %d row change(s), decoded with pgoutput\n",
			len(envelopes), changes)
	}
	// Outside the -quiet branch on purpose. -quiet suppresses PROGRESS, and a
	// coverage gap is not progress: it is the statement that silence from this
	// source is no longer evidence that nothing happened. Reporting it only when
	// the operator wanted a running commentary made the quietest deployment --
	// the scripted one -- the blindest.
	reportRetention(ctx, *dsn, *slot, *sourceID, *lineage, *signalPath, led)
}

// stream runs the pipeline over the live source and returns this window's
// evidence, read back from the ledger.
//
// THE PIPELINE RATHER THAN A DRAIN LOOP, and that is what makes the slot
// advance. A first version read envelopes and wrote them to a file, never
// acknowledging anything -- so the replication slot never moved and every
// capture replayed the whole stream from the beginning. In the demo that meant
// beat 3 re-observed beat 2's 287 transactions and dropped its finding from
// HIGH to MEDIUM.
//
// Acknowledging is what advances the slot, and the rule for acknowledging is
// the pipeline's whole reason to exist: never past what the ledger durably
// holds. Hand-rolling that here would be reimplementing the one piece of this
// system that has a fault matrix.
func stream(ctx context.Context, connect supervisor.Connect, led ledger.Ledger, idle time.Duration, sourceID, lineage string, attempts int) ([]evidence.Envelope, error) {
	// The derived context is cancelled by the idle timer, so it cannot be used
	// to ask whether the CALLER gave up. Conflating the two is what made this
	// function discard every pipeline error: `ctx.Err() == nil` was false on
	// every normal exit, so the guard reduced to "report errors only if they
	// happen before the idle timeout", and a failed acknowledgement after the
	// timer was dropped in silence.
	parent := ctx
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Where this window starts: whatever the ledger already held before we
	// streamed anything. Taken before the run, because after it the answer has
	// moved. On a fresh ledger this is the zero position and the window is
	// everything; on the demo's shared ledger it is where the previous beat
	// stopped, which is what keeps beat 2 from re-reporting beat 1.
	start, _, err := led.Accepted(context.Background(), sourceID, lineage)
	if err != nil {
		return nil, fmt.Errorf("asking the ledger where this window starts: %w", err)
	}

	// SUPERVISED, so a database that restarts does not end monitoring.
	//
	// Measured before this: one `docker restart` produced
	//
	//	PIPELINE ERROR: source rs: receive: receive message failed: unexpected EOF
	//
	// and the process exited. Correctly loud, and terminal. Meanwhile the slot
	// keeps its write-ahead log on the customer's primary -- one abandoned slot
	// over a single 150,000-row insert-and-delete cycle went from 400 bytes to
	// 315 MB -- so the product's own footprint starts consuming the disk of the
	// database it was hired to protect (#104).
	//
	// internal/supervisor was built for this and had ZERO production callers;
	// the only mention of it outside its own package was a comment. This is
	// that wiring. Reconnecting is only safe because the ledger is durable: a
	// reconnect resumes from the position the ledger vouches for, and against
	// the old in-memory ledger it would have replayed into a store that had
	// just forgotten everything.
	var (
		mu       sync.Mutex
		watchers []*idleSource
	)
	sup := supervisor.New(func(c context.Context) (source.Source, error) {
		src, err := connect(c)
		if err != nil {
			return nil, err
		}
		// The source underneath must be able to acknowledge, or the slot never
		// moves. A real runtime question: connect returns a source.Source, and
		// one that cannot checkpoint is a legitimate thing to hand back.
		ack, ok := src.(source.Checkpointer)
		if !ok {
			src.Close()
			return nil, fmt.Errorf("this source cannot acknowledge, so the replication slot " +
				"would never advance and every capture would replay the whole stream")
		}
		w := &idleSource{Source: src, ack: ack, idle: idle, cancel: cancel}
		mu.Lock()
		watchers = append(watchers, w)
		mu.Unlock()
		return w, nil
	}, led, supervisor.Options{
		MaxAttempts: attempts,
		Observe:     reportSupervision,
	})

	err = sup.Run(ctx)

	mu.Lock()
	for _, w := range watchers {
		w.wait(cancel)
	}
	mu.Unlock()

	if err != nil && parent.Err() == nil {
		return nil, err
	}

	// This window, ASKED OF THE LEDGER rather than assembled from what passed
	// through the wrapper.
	//
	// The wrapper's list was what had been handed to the pipeline, which is not
	// the same set. The pipeline can receive a transaction and then fail to
	// accept it -- a cancelled context is the ordinary case -- so the list
	// named transactions the ledger had never been given, and the readback
	// reported "the ledger accepted X and does not hold it": a claim of
	// evidence loss in the one component whose reason to exist is that its
	// record can be trusted, produced by somebody pressing ^C.
	//
	// Moving the record after the hand-over narrowed that window and did not
	// close it, which is what CI found and a local run did not. Asking the
	// ledger closes it, because the question the caller actually has is what
	// the ledger holds for this window -- and that is what the verdict is
	// computed from and what the demo says out loud.
	//
	// It also settles duplicate delivery for free: a redelivered transaction is
	// one stored record, so it appears once here rather than twice.
	out, err := led.Since(context.Background(), sourceID, lineage, start, 0)
	if err != nil {
		return nil, fmt.Errorf("reading this window back from the ledger: %w", err)
	}

	// AN EMPTY WINDOW IS NOT A CAPTURE. The same rule the rest of the tree
	// follows: an empty file looks like evidence and is not, and a verdict over
	// nothing is not a verdict.
	//
	// This lived in main(), where nothing could reach it — so removing it
	// survived a mutation run against the whole suite, and the connector would
	// have written an empty NDJSON and exited 0. It belongs here, beside the
	// only place a window is produced.
	if len(out) == 0 {
		return nil, fmt.Errorf("the stream carried no committed transactions")
	}
	return out, nil
}

// reportSupervision says what the supervisor saw, on stderr.
//
// The supervisor reports and does not judge -- what counts as "degraded", and
// what a retention valve does when a budget is crossed, are policy questions
// left to the caller (#88). So is this: it states the facts and names the
// consequence, and decides nothing.
//
// It matters that a reconnect is VISIBLE. A consumer that quietly reconnects in
// a loop looks identical to one that is working, and the whole point of #104 is
// that the previous behaviour -- dying, silently, while the slot kept growing
// -- was invisible until somebody went looking.
func reportSupervision(e supervisor.Event) {
	for _, line := range supervisionLines(e) {
		fmt.Fprintln(os.Stderr, line)
	}
}

// supervisionLines is what reportSupervision would print, as data.
//
// SPLIT OUT SO IT CAN BE TESTED. Making reportSupervision a no-op survived a
// mutation run against the whole suite, live tests included: the live reconnect
// test asserts that a reconnect HAPPENED and never that anything was said about
// it. #104's own claim is that a reconnect must be visible -- "a consumer that
// quietly reconnects in a loop looks identical to one that is working" -- and
// nothing checked the visible half.
func supervisionLines(e supervisor.Event) []string {
	if e.Err == nil {
		return nil
	}
	lines := []string{fmt.Sprintf("the stream stopped after %s on attempt %d: %v",
		e.Ran.Round(time.Millisecond), e.Attempt, e.Err)}
	if e.Backoff > 0 {
		lines = append(lines, fmt.Sprintf("  reconnecting in %s. The replication slot keeps "+
			"its write-ahead log for the whole gap, on the server's disk.", e.Backoff))
	}
	// SAID ONCE PER RUN OF FAILURES, at the first one, and only when a retry
	// is coming: the coverage-gap signal is written when the stream ends, so
	// while this process is reconnecting it cannot report a lost or vanished
	// slot, and the only thing that can notice the silence is the platform.
	// A limitation an operator learns from a document is a surprise; this is
	// where it stops being one. The last attempt before giving up says
	// nothing here, because the stream is about to end and the reporter to run.
	if e.Backoff > 0 && e.Consecutive <= 1 {
		lines = append(lines, "  NO COVERAGE-GAP SIGNAL IS WRITTEN WHILE RECONNECTING. If the slot is lost or "+
			"gone, the record has a hole from here that this process cannot report until the stream "+
			"ends. Only the platform's liveness expectation per source can notice the silence -- "+
			"Elastio must hold one (docs/design/integration.md 12.2.1).")
	}
	return lines
}

// idleSource ends the stream once it has been quiet.
//
// It used to also remember what passed through, so the caller could ask the
// ledger for exactly those transactions. That was the wrong question: what
// passed through is not what was accepted. The caller asks the ledger for the
// window directly now.
//
// A live source never ends by itself, which is correct for a running deployment
// and wrong for a command that has to finish. The pipeline stops when the
// envelope channel closes, so closing it on silence is how a one-shot capture
// ends without pretending the database is finished.
type idleSource struct {
	source.Source
	ack    source.Checkpointer
	idle   time.Duration
	cancel context.CancelFunc

	mu   sync.Mutex
	done chan struct{}
}

// A BUILD FAILURE, not a check.
//
// The runtime assertion in stream() looks like it guards this and does not: it
// asserts on the source being wrapped, which is always a *pgoutput.Source and
// always a Checkpointer, so it cannot fail. The type whose interface set can
// actually regress is this one -- embedding source.Source gives it the Source
// methods and NOT Checkpointer, the pipeline's type assertion then fails
// silently, nothing is ever acknowledged, and the slot never moves.
//
// That defect has already happened once: every capture replayed the whole
// stream from the beginning, and the demo's beat 3 re-observed beat 2's 287
// transactions and dropped its finding from HIGH to MEDIUM. Deleting
// Acknowledge below now stops the build instead.
var _ source.Checkpointer = (*idleSource)(nil)

// wait stops the forwarding goroutine and blocks until it has returned, so this
// command does not exit with a goroutine still holding the transport.
func (s *idleSource) wait(cancel context.CancelFunc) {
	cancel()
	s.mu.Lock()
	done := s.done
	s.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Acknowledge forwards to the source underneath, which is what advances the
// replication slot. Embedding source.Source alone would have satisfied the
// Source interface and silently dropped this.
func (s *idleSource) Acknowledge(ctx context.Context, pos evidence.Position) error {
	return s.ack.Acknowledge(ctx, pos)
}

func (s *idleSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, errs := s.Source.Envelopes(ctx)
	out := make(chan evidence.Envelope)

	s.mu.Lock()
	s.done = make(chan struct{})
	done := s.done
	s.mu.Unlock()

	go func() {
		defer close(done)
		defer close(out)
		timer := time.NewTimer(s.idle)
		defer timer.Stop()

		for {
			select {
			case env, ok := <-in:
				if !ok {
					return
				}
				select {
				case out <- env:
				case <-ctx.Done():
					return
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(s.idle)

			case <-timer.C:
				// Quiet long enough. Cancelling stops the transport too, so the
				// connection is not left waiting on a server that has nothing
				// to say.
				s.cancel()
				return

			case <-ctx.Done():
				return
			}
		}
	}()

	return out, errs
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell-stream: "+format+"\n", args...)
	os.Exit(1)
}

// reportRetention says what this slot is costing the database.
//
// internal/retention has existed, tested, with NO PRODUCTION CALLER -- its only
// importer was its own live test. Meanwhile the hazard it measures is the one
// that gets a tool uninstalled: an unconsumed slot holds write-ahead log on the
// customer's primary, measured at 400 bytes to 315 MB across a single
// 150,000-row insert-and-delete cycle (#104).
//
// IT REPORTS AND DOES NOT JUDGE. retention.Assess needs a byte budget, and what
// that budget should be -- and what should happen at it -- is #88, an open
// decision with a real cost on both sides. An observation needs no threshold:
// "this slot is holding 41 MB, status reserved" is a fact, and a fact is what a
// DBA watching a new tool actually wants.
//
// Failing to observe is not failing to stream. The evidence is already written
// and acknowledged by the time this runs, so a broken observation must not turn
// a successful capture into an error.
// acceptedPositions is the one thing reportRetention needs from the ledger:
// the boundary of what Quell durably holds.
type acceptedPositions interface {
	Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error)
}

// lastAccepted is the last position the ledger durably holds for the source,
// as text, or "" when it holds nothing. THE LEDGER IS THE AUTHORITY for what
// Quell observed, not the server: the ledger is written before the position
// is acknowledged, so the server's confirmed position can trail it -- and a
// vanished slot takes the server's position with it while the ledger keeps
// Quell's.
func lastAccepted(ctx context.Context, led acceptedPositions, sourceID, lineage string) string {
	pos, ok, err := led.Accepted(ctx, sourceID, lineage)
	if err != nil || !ok {
		return ""
	}
	return pos.Raw
}

func reportRetention(ctx context.Context, dsn, slot, sourceID, lineage, signalPath string, led acceptedPositions) {
	// On either "could not look" the signal file is left exactly as it was.
	// Nothing is known, and removing it would say "healthy" about a slot
	// nobody saw.
	mon, err := retention.Connect(ctx, dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "retention: could not look: %v\n", err)
		return
	}
	defer mon.Close(context.Background())

	obs, err := mon.Observe(ctx, slot)
	if err != nil {
		fmt.Fprintf(os.Stderr, "retention: could not look: %v\n", err)
		return
	}
	// ONE SENTENCE FOR A GAP, on the terminal and on the signal. The terminal
	// used to print retentionLine, which has no ledger and said the discarded
	// range "was never read" -- false whenever the ledger was ahead of the
	// acknowledgement -- while the signal beside it carried the boundary.
	f, gap := gapFinding(obs, slot, sourceID, lineage, time.Now(), lastAccepted(ctx, led, sourceID, lineage))
	if gap {
		fmt.Fprintln(os.Stderr, "retention: COVERAGE GAP -- "+f.Explanation)
	} else {
		fmt.Fprintln(os.Stderr, retentionLine(obs, slot))
	}
	if signalPath == "" {
		return
	}
	var s *qsignal.Signal
	if gap {
		if sg, ok := qsignal.FromFinding(f); ok {
			s = &sg
		}
	}
	if err := qsignal.Write(signalPath, s); err != nil {
		fmt.Fprintf(os.Stderr, "coverage gap signal: %v\n", err)
	}
}

// gapFinding is a coverage gap in the shape the platform consumes. A lost or
// vanished slot used to reach a terminal and nothing else, so on the board a
// blind hour and a quiet hour looked the same -- the one confusion a monitor
// cannot afford. It is a Finding so that everything downstream of a finding
// works unchanged, and UNDECIDABLE because a gap is the strongest form of
// "Quell could not judge this span", which the platform already reads as INFO
// rather than silence.
//
// Each call is one OBSERVATION, at a moment, of a slot, for a reason, from a
// position -- and all four are in the identity. Without them every gap on a
// source was one id with no time, so a new blind period after recovery would
// have deduplicated into an old one. Repeated polling of one continuing gap
// produces one event per look; grouping those into an episode is the
// platform's correlation, as it is for every other finding.
//
// The boundary is the LEDGER'S last accepted position, never the server's
// confirmed_flush_lsn: Quell writes the ledger before it acknowledges, so the
// server's position can trail what Quell holds, and it was once published as
// "nothing after this was observed" -- false whenever the two differ. The
// server's position is carried beside it as server state.
func gapFinding(obs retention.Observation, slot, sourceID, lineage string, at time.Time, lastAccepted string) (rules.Finding, bool) {
	var reason string
	switch {
	case !obs.Exists:
		reason = "missing"
	case strings.EqualFold(obs.Status, "lost"):
		reason = "lost"
	default:
		return rules.Finding{}, false
	}
	cov := &rules.Coverage{Slot: slot, Lineage: lineage, Reason: reason,
		ObservedAt: at.UTC().Format(time.RFC3339Nano), LastAccepted: lastAccepted}
	if obs.Exists && obs.ConfirmedFlushLSN != 0 {
		cov.ServerConfirmed = lsn(obs.ConfirmedFlushLSN)
	}
	f := rules.Finding{
		RulesetVersion: rules.RulesetVersion,
		FeatureVersion: rules.FeatureVersion,
		Detector:       rules.DetectorCoverageGap,
		Verdict:        rules.VerdictUndecidable,
		Severity:       rules.SeverityNone,
		Coverage:       cov,
		Checks:         []rules.Check{{Name: "replication-slot", Applied: true, Detail: gapDetail(cov)}},
		Explanation:    gapExplanation(sourceID, cov),
	}
	return f.WithIdentity(sourceID), true
}

// gapDetail is the structured check's sentence and gapExplanation the
// finding's, BOTH FROM THE ONE RECORD, so they cannot disagree about the same
// boundary. The explanation had come from retentionLine, which has no ledger,
// and said the discarded range "was never read" beside a check saying the
// ledger holds it.
func gapDetail(c *rules.Coverage) string {
	var b strings.Builder
	switch c.Reason {
	case "missing":
		fmt.Fprintf(&b, "replication slot %q does not exist; the position it held went with it", c.Slot)
	default:
		fmt.Fprintf(&b, "the server reports replication slot %q as lost; write-ahead log it still "+
			"required has been discarded", c.Slot)
	}
	if c.LastAccepted != "" {
		fmt.Fprintf(&b, "; Quell holds evidence through %s on lineage %s, and what committed after it is unknown",
			c.LastAccepted, c.Lineage)
	} else {
		fmt.Fprintf(&b, "; Quell holds no evidence for lineage %s, so no boundary can be stated", c.Lineage)
	}
	if c.ServerConfirmed != "" {
		fmt.Fprintf(&b, " (the server had confirmed %s)", c.ServerConfirmed)
	}
	return b.String()
}

func gapExplanation(sourceID string, c *rules.Coverage) string {
	var b strings.Builder
	switch c.Reason {
	case "missing":
		fmt.Fprintf(&b, "replication slot %s is gone, and the position it held went with it. ", c.Slot)
	default:
		fmt.Fprintf(&b, "the server reports replication slot %s as lost, so write-ahead log this slot still "+
			"required has been discarded. ", c.Slot)
	}
	if c.LastAccepted != "" {
		fmt.Fprintf(&b, "Quell holds evidence for source %s on lineage %s through %s; what committed after "+
			"that is unknown and cannot be read from this source", sourceID, c.Lineage, c.LastAccepted)
	} else {
		fmt.Fprintf(&b, "Quell holds no evidence for source %s on lineage %s, so no boundary can be stated, "+
			"and what committed cannot be read from this source", sourceID, c.Lineage)
	}
	if c.ServerConfirmed != "" {
		fmt.Fprintf(&b, " (the server had confirmed %s)", c.ServerConfirmed)
	}
	b.WriteString(". Silence from this source is not evidence that nothing happened")
	return b.String()
}

// lsn renders a position the way PostgreSQL prints one.
func lsn(v uint64) string { return fmt.Sprintf("%X/%X", uint32(v>>32), uint32(v)) }

// retentionLine is the sentence reportRetention prints, as data.
//
// SPLIT OUT SO IT CAN BE TESTED, and it needed testing: two mutations survived
// the whole suite here. Collapsing the unknown-cap case restored the exact
// claim #159 removed -- printing "max_slot_wal_keep_size = -1" as fact about a
// server that would not say -- and dropping the not-exists case reported a
// VANISHED slot as one holding 0 bytes with an empty status, which reads as
// healthy. Neither is reachable from a test that needs a live server, which is
// why neither had one.
func retentionLine(obs retention.Observation, slot string) string {
	// COVERAGE IS REPORTED BEFORE COST.
	//
	// Everything below this point answers "what is this slot costing the
	// database". The two cases here answer a different and worse question:
	// whether there is a hole in the record. Greg confirmed on 2026-08-30 that
	// Quell is a monitor -- "they are investigating an alert" -- and for a
	// monitor silence has to mean nothing happened. If it can also mean we were
	// blind for a while, an operator cannot tell the two apart, and the product
	// is unreliable in the one way that matters.
	//
	// So a lost slot is not a status word inside a sentence about megabytes. It
	// is the sentence.
	// The two gap branches are the SAFE FALLBACK for a caller with no ledger
	// in hand -- they claim no boundary and never say what was or was not
	// read, because this function cannot know. reportRetention does not print
	// them: it has the ledger, and prints the gap finding's own sentence. They
	// stay so that a vanished slot is never described by the cost report
	// below as holding 0 bytes with an empty status, which reads as healthy.
	if !obs.Exists {
		return fmt.Sprintf("retention: COVERAGE GAP -- slot %s is gone, and the position it held went with it; "+
			"what committed after Quell's last accepted evidence cannot be read from this source, and "+
			"silence from it is not evidence that nothing happened", slot)
	}
	if strings.EqualFold(obs.Status, "lost") {
		return fmt.Sprintf("retention: COVERAGE GAP -- the server reports slot %s as lost, so write-ahead log this "+
			"slot still required has been discarded. What the discarded range held cannot be re-read from "+
			"this source; silence from this source is not evidence that nothing happened", slot)
	}

	// Three states, not two. "The server would not say" is not "there is no
	// cap": one is a fact about the server, the other about our reading of it,
	// and printing the second when we mean the first is an unconditional claim
	// with nothing behind it.
	//
	// "will never raise ... by itself" was also wider than the evidence.
	// PostgreSQL can invalidate a slot for reasons unrelated to volume --
	// insufficient wal_level, a recovery conflict on a standby, an idle-slot
	// timeout from 17 -- so this names the mechanism it can speak for.
	var capped string
	switch {
	case obs.ServerCapped:
		capped = "the server has a cap set"
	case obs.ServerCapUnknown:
		capped = "the server would not report whether max_slot_wal_keep_size is set, " +
			"so treat this slot as having no volume ceiling"
	default:
		capped = "no cap set (max_slot_wal_keep_size = -1), so no volume will make the " +
			"server raise unreserved or lost by itself"
	}
	return fmt.Sprintf("retention: slot %s holds %s of write-ahead log, status %q; %s",
		obs.Slot, retention.HumanBytes(obs.HeldBytes), obs.Status, capped)
}
