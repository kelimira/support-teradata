package pipeline_test

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/pipeline"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// event records what happened and in what order. The ORDER is the contract.
type event struct {
	kind string // "accept" or "acknowledge"
	id   string
}

type recordingLedger struct {
	log     *[]event
	inner   ledger.Ledger
	failOn  string
	failErr error
}

func (r *recordingLedger) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	if r.failOn != "" && e.LogicalID() == r.failOn {
		return false, r.failErr
	}
	*r.log = append(*r.log, event{"accept", e.LogicalID()})
	return r.inner.Accept(ctx, e)
}
func (r *recordingLedger) Get(ctx context.Context, id string) (evidence.Envelope, bool, error) {
	return r.inner.Get(ctx, id)
}
func (r *recordingLedger) Since(ctx context.Context, s, l string, a evidence.Position, n int) ([]evidence.Envelope, error) {
	return r.inner.Since(ctx, s, l, a, n)
}
func (r *recordingLedger) Accepted(ctx context.Context, s, l string) (evidence.Position, bool, error) {
	return r.inner.Accepted(ctx, s, l)
}

// recordingSource emits envelopes and records acknowledgements.
type recordingSource struct {
	envs      []evidence.Envelope
	log       *[]event
	ackErr    error
	failOn    string
	streamErr error
}

func (s *recordingSource) ID() string { return "src" }

func (s *recordingSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for _, e := range s.envs {
			select {
			case out <- e:
			case <-ctx.Done():
				return
			}
		}
		if s.streamErr != nil {
			errs <- s.streamErr
		}
	}()
	return out, errs
}

func (s *recordingSource) Acknowledge(ctx context.Context, pos evidence.Position) error {
	if s.failOn != "" && pos.Raw == s.failOn {
		return s.ackErr
	}
	*s.log = append(*s.log, event{"acknowledge", pos.Raw})
	return nil
}

func (s *recordingSource) Close() error { return nil }

func env(n int) evidence.Envelope {
	id := fmt.Sprintf("%d", n)
	k := id
	return evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion,
		SourceID:      "src", SourceType: evidence.SourcePostgreSQL, Lineage: "1",
		TransactionRef: id,
		Begin:          evidence.Position{Raw: id, Ordinal: uint64(n)},
		Commit:         evidence.Position{Raw: id, Ordinal: uint64(n)},
		CommitTime:     evidence.NewTimestamp(time.Date(2026, 8, 20, 2, n, 0, 0, time.UTC)),
		Changes: []evidence.Change{{
			Seq: 0, Operation: evidence.OpDelete, Schema: "public", Table: "t",
			Key: map[string]*string{"id": &k},
		}},
	}
}

// THE RULE THE PACKAGE EXISTS FOR.
//
// A source may never acknowledge a position whose evidence is not durably
// accepted. PostgreSQL frees the WAL behind an acknowledged position, so getting
// this backwards loses evidence permanently — no retry recovers it, and nothing
// downstream can tell a dropped transaction from one that never happened.
func TestNothingIsAcknowledgedBeforeItIsAccepted(t *testing.T) {
	var log []event
	src := &recordingSource{envs: []evidence.Envelope{env(1), env(2), env(3)}, log: &log}
	led := &recordingLedger{log: &log, inner: ledger.NewMemory()}

	p := pipeline.New(src, led)
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(log) != 6 {
		t.Fatalf("recorded %d events, expected 3 accepts and 3 acknowledgements: %v", len(log), log)
	}
	// Strictly alternating, accept first, and each acknowledgement naming the
	// transaction just accepted.
	for i := 0; i < len(log); i += 2 {
		if log[i].kind != "accept" {
			t.Errorf("event %d is %s, expected an accept", i, log[i].kind)
		}
		if log[i+1].kind != "acknowledge" {
			t.Errorf("event %d is %s, expected an acknowledgement", i+1, log[i+1].kind)
		}
		// The acknowledgement names the position the LEDGER reports as accepted,
		// which for an in-order stream is the transaction just stored. The
		// accept records a logical id and the acknowledgement a raw position;
		// they identify the same transaction in different terms.
		want := fmt.Sprintf("%d", i/2+1)
		if log[i+1].id != want {
			t.Errorf("acknowledged %s, expected the position of the transaction just accepted (%s)", log[i+1].id, want)
		}
	}

	accepted, dup, acked := p.Stats()
	if accepted != 3 || dup != 0 || acked != 3 {
		t.Errorf("stats are accepted=%d duplicate=%d acked=%d, expected 3/0/3", accepted, dup, acked)
	}
}

// A failed accept stops the run, and NOTHING is acknowledged past it. Continuing
// would acknowledge a position whose evidence was never stored.
func TestAFailedAcceptAcknowledgesNothingFurther(t *testing.T) {
	var log []event
	src := &recordingSource{envs: []evidence.Envelope{env(1), env(2), env(3)}, log: &log}
	led := &recordingLedger{
		log: &log, inner: ledger.NewMemory(),
		failOn: env(2).LogicalID(), failErr: errors.New("disk full"),
	}

	err := pipeline.New(src, led).Run(context.Background())
	if err == nil {
		t.Fatal("a failed accept did not stop the run")
	}
	if !strings.Contains(err.Error(), "accepting") {
		t.Errorf("stopped for the wrong reason: %v", err)
	}

	for _, e := range log {
		if e.kind == "acknowledge" && e.id != "1" {
			t.Errorf("acknowledged %s after the accept of transaction 2 failed", e.id)
		}
	}
}

// An acknowledgement failure stops the run rather than being retried silently. A
// source that believes it has checkpointed further than it has resumes from the
// wrong place, and the gap between the two is evidence nobody will look for.
func TestAFailedAcknowledgementStopsTheRun(t *testing.T) {
	var log []event
	src := &recordingSource{
		envs: []evidence.Envelope{env(1), env(2), env(3)}, log: &log,
		failOn: "2", ackErr: errors.New("connection reset"),
	}
	led := &recordingLedger{log: &log, inner: ledger.NewMemory()}

	p := pipeline.New(src, led)
	err := p.Run(context.Background())
	if err == nil {
		t.Fatal("a failed acknowledgement did not stop the run")
	}
	if !strings.Contains(err.Error(), "after accepting it") {
		t.Errorf("the error does not say the evidence was stored: %v", err)
	}
	if _, _, acked := p.Stats(); acked != 1 {
		t.Errorf("acknowledged %d, expected only the first", acked)
	}
	if p.AcknowledgedThrough().Raw != "1" {
		t.Errorf("acknowledged through %q, expected 1", p.AcknowledgedThrough().Raw)
	}
}

// Redelivery is expected, not an error: the ledger reports it as "not new" and
// the position is still acknowledged, because the evidence IS durably held.
func TestRedeliveryIsAcknowledgedAndCountedSeparately(t *testing.T) {
	var log []event
	led := &recordingLedger{log: &log, inner: ledger.NewMemory()}
	src := &recordingSource{envs: []evidence.Envelope{env(1), env(1), env(2)}, log: &log}

	p := pipeline.New(src, led)
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	accepted, dup, acked := p.Stats()
	if accepted != 2 || dup != 1 {
		t.Errorf("accepted=%d duplicate=%d, expected 2 and 1", accepted, dup)
	}
	if acked != 3 {
		t.Errorf("acknowledged %d; a redelivered transaction is durably held and may be acknowledged", acked)
	}
}

// A source with no checkpoint still has its evidence stored. Checkpointer is a
// separate interface precisely so a fixture source does not need a method that
// exists only to return nil.
func TestASourceThatCannotCheckpointStillStoresEvidence(t *testing.T) {
	var log []event
	led := &recordingLedger{log: &log, inner: ledger.NewMemory()}

	p := pipeline.New(plainSource{envs: []evidence.Envelope{env(1), env(2)}}, led)
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	accepted, _, acked := p.Stats()
	if accepted != 2 {
		t.Errorf("accepted %d, expected 2", accepted)
	}
	if acked != 0 {
		t.Errorf("acknowledged %d on a source with no checkpoint", acked)
	}
}

type plainSource struct{ envs []evidence.Envelope }

func (plainSource) ID() string { return "plain" }
func (s plainSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	out := make(chan evidence.Envelope)
	errs := make(chan error, 1)
	go func() {
		defer close(out)
		defer close(errs)
		for _, e := range s.envs {
			out <- e
		}
	}()
	return out, errs
}
func (plainSource) Close() error { return nil }

// A stream error surfaces even after everything already sent was stored.
func TestAStreamErrorIsReported(t *testing.T) {
	var log []event
	src := &recordingSource{
		envs: []evidence.Envelope{env(1)}, log: &log,
		streamErr: errors.New("decoding message: unknown type"),
	}
	led := &recordingLedger{log: &log, inner: ledger.NewMemory()}

	p := pipeline.New(src, led)
	err := p.Run(context.Background())
	if err == nil {
		t.Fatal("a stream error was not reported")
	}
	if !strings.Contains(err.Error(), "unknown type") {
		t.Errorf("the cause is lost: %v", err)
	}
	// What arrived before the failure is still stored and acknowledged.
	if accepted, _, acked := p.Stats(); accepted != 1 || acked != 1 {
		t.Errorf("accepted=%d acked=%d; evidence received before the error is still evidence", accepted, acked)
	}
}

// laggingLedger accepts everything but reports a lower accepted position than the
// transaction just stored — the shape of a ledger whose durable write has not
// completed for later transactions, or one recovering from a partial batch.
type laggingLedger struct {
	inner  ledger.Ledger
	lag    uint64
	last   evidence.Position
	first  uint64
	broken bool
}

func (l *laggingLedger) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	l.last = e.Commit
	if l.first == 0 {
		l.first = e.Commit.Ordinal
	}
	return l.inner.Accept(ctx, e)
}
func (l *laggingLedger) Get(ctx context.Context, id string) (evidence.Envelope, bool, error) {
	return l.inner.Get(ctx, id)
}
func (l *laggingLedger) Since(ctx context.Context, s, ln string, a evidence.Position, n int) ([]evidence.Envelope, error) {
	return l.inner.Since(ctx, s, ln, a, n)
}
func (l *laggingLedger) Accepted(ctx context.Context, s, ln string) (evidence.Position, bool, error) {
	if l.broken {
		// Models a ledger that accepted something and reports nothing — which
		// its own contract forbids, and which the pipeline must refuse to guess
		// past.
		return evidence.Position{}, false, nil
	}
	if l.first == 0 {
		return evidence.Position{}, false, nil
	}
	behind := l.last.Ordinal - l.lag
	if behind < l.first {
		behind = l.first
	}
	return evidence.Position{Raw: fmt.Sprintf("%d", behind), Ordinal: behind}, true, nil
}

// THE POSITION COMES FROM THE LEDGER, NOT FROM THE ENVELOPE IN HAND.
//
// Acknowledging env.Commit assumes the accept covered exactly that and that
// nothing earlier is outstanding. When the ledger reports less than the envelope
// just handed over, acknowledging the envelope releases WAL for evidence the
// ledger does not claim to hold — which is the defect the Ledger interface's own
// comment records the prototype shipping: advancing the replication position on
// receipt, so a crash produced a silent gap.
func TestTheAcknowledgedPositionComesFromTheLedger(t *testing.T) {
	var log []event
	src := &recordingSource{envs: []evidence.Envelope{env(1), env(2), env(3)}, log: &log}
	led := &laggingLedger{inner: ledger.NewMemory(), lag: 1}

	p := pipeline.New(src, led)
	if err := p.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	var acked []string
	for _, e := range log {
		if e.kind == "acknowledge" {
			acked = append(acked, e.id)
		}
	}
	// The ledger reports one behind the transaction just accepted, floored at the
	// first thing it holds.
	want := []string{"1", "1", "2"}
	if len(acked) != len(want) {
		t.Fatalf("acknowledged %v, expected %v — the envelope's own position was used instead of the ledger's", acked, want)
	}
	for i := range want {
		if acked[i] != want[i] {
			t.Errorf("acknowledgement %d is %s, expected %s", i, acked[i], want[i])
		}
	}
	if p.AcknowledgedThrough().Ordinal != 2 {
		t.Errorf("acknowledged through %d, expected 2 — one behind the last transaction accepted", p.AcknowledgedThrough().Ordinal)
	}
}

// A ledger reporting nothing accepted immediately after accepting is broken, and
// acknowledging on a guess is how WAL gets released for evidence that is not
// there. The flag exists so an empty ledger cannot be misread as "acknowledged
// up to position zero".
func TestALedgerReportingNothingAcceptedStopsTheRun(t *testing.T) {
	var log []event
	src := &recordingSource{envs: []evidence.Envelope{env(1)}, log: &log}
	led := &laggingLedger{inner: ledger.NewMemory(), broken: true}

	err := pipeline.New(src, led).Run(context.Background())
	if err == nil {
		t.Fatal("a ledger reporting nothing accepted did not stop the run")
	}
	if !strings.Contains(err.Error(), "nothing accepted") {
		t.Errorf("stopped for the wrong reason: %v", err)
	}
	for _, e := range log {
		if e.kind == "acknowledge" {
			t.Errorf("acknowledged %s while the ledger reported nothing accepted", e.id)
		}
	}
}

// End to end with the real decode path: recorded PostgreSQL bytes through the
// pgoutput source, into the ledger, with acknowledgement gated on durability.
func TestTheRealSourceAcknowledgesOnlyWhatTheLedgerHolds(t *testing.T) {
	msgs := loadCaptureHex(t, "../../testdata/pgoutput/capture.hex")
	tr := &countingTransport{msgs: msgs}
	src := pgoutput.NewSource("qw", "1", tr)
	led := ledger.NewMemory()

	p := pipeline.New(src, led)
	if err := p.Run(context.Background()); err != nil && !errors.Is(err, source.ErrEndOfStream) {
		t.Fatalf("run: %v", err)
	}

	accepted, _, acked := p.Stats()
	if accepted != 5 {
		t.Errorf("accepted %d transactions, expected 5", accepted)
	}
	if acked != 5 {
		t.Errorf("acknowledged %d, expected 5", acked)
	}

	// THE INVARIANT: no WAL may be released for a transaction nobody has.
	//
	// Stated in the right space, which is not the one this test used to state
	// it in. It asserted `confirmed == ledger's accepted COMMIT position`, and
	// that equality held only because of #105 -- the connector was confirming
	// the commit position, so the server resumed AT the last transaction and
	// redelivered it on every reconnect.
	//
	// What is confirmed now is the transaction's END position, one record
	// further on. That is past the commit position and it is still safe, for a
	// reason worth writing down rather than trusting: the span between a
	// transaction's commit position and its end position is that transaction's
	// own commit record, and no other transaction's commit can lie inside a
	// single record. So releasing it releases nothing but evidence we hold.
	//
	// The checkable form of "nothing but evidence we hold" is therefore not an
	// equality. It is: every position confirmed is strictly before the commit
	// position of the NEXT transaction -- the one that had not been accepted
	// when that acknowledgement was sent.
	held, ok, err := led.Accepted(context.Background(), "qw", "1")
	if err != nil || !ok {
		t.Fatalf("ledger reports nothing accepted: ok=%v err=%v", ok, err)
	}
	commits := commitPositions(t, msgs)
	if len(commits) != len(tr.confirmed) {
		t.Fatalf("%d transactions but %d acknowledgements", len(commits), len(tr.confirmed))
	}
	if last := tr.lastConfirmed(); last <= held.Ordinal {
		t.Errorf("confirmed %d, which is not past the last accepted commit %d — the stream "+
			"resumes at that transaction and redelivers it forever", last, held.Ordinal)
	}
	for i, c := range tr.confirmed {
		if c < commits[i] {
			t.Errorf("acknowledgement %d confirmed %d, before its own transaction's commit %d",
				i, c, commits[i])
		}
		if i+1 < len(commits) && c >= commits[i+1] {
			t.Errorf("acknowledgement %d confirmed %d, at or past the commit position %d of a "+
				"transaction the ledger did not hold yet — that releases WAL for evidence nobody has",
				i, c, commits[i+1])
		}
	}
}

// commitPositions decodes the same capture independently and returns each
// transaction's commit position, so the assertions above compare against the
// stream rather than against the pipeline's own bookkeeping.
func commitPositions(t *testing.T, msgs [][]byte) []uint64 {
	t.Helper()
	src := pgoutput.NewSource("qw", "1", &countingTransport{msgs: msgs})
	out, errs := src.Envelopes(context.Background())
	var got []uint64
	for env := range out {
		got = append(got, env.Commit.Ordinal)
	}
	for err := range errs {
		if err != nil && !errors.Is(err, source.ErrEndOfStream) {
			t.Fatalf("decoding the capture a second time: %v", err)
		}
	}
	return got
}

type countingTransport struct {
	msgs      [][]byte
	pos       int
	confirmed []uint64
}

func (c *countingTransport) Next(ctx context.Context) ([]byte, error) {
	if c.pos >= len(c.msgs) {
		return nil, io.EOF
	}
	m := c.msgs[c.pos]
	c.pos++
	return m, nil
}
func (c *countingTransport) Confirm(ctx context.Context, lsn uint64) error {
	c.confirmed = append(c.confirmed, lsn)
	return nil
}
func (c *countingTransport) Close() error { return nil }
func (c *countingTransport) lastConfirmed() uint64 {
	if len(c.confirmed) == 0 {
		return 0
	}
	return c.confirmed[len(c.confirmed)-1]
}

func loadCaptureHex(t *testing.T, path string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" {
			continue
		}
		b, err := hex.DecodeString(line)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
	}
	return out
}

// The ledger's Accepted is documented as the only authority on what a source may
// acknowledge, and its ERROR path was exercised by nothing: a mutation replacing
// the check with `_ = err` survived every test in this package.
//
// It matters because the contract permits returning a position AND an error --
// any SQL-backed implementation does exactly that on a scan failure. Ignoring
// the error then acknowledges a position the ledger did not vouch for.
type failingAccepted struct {
	ledger.Ledger
	pos evidence.Position
}

func (f failingAccepted) Accepted(context.Context, string, string) (evidence.Position, bool, error) {
	// A position, a true flag, AND an error: the shape the contract allows and
	// the one that makes ignoring the error dangerous.
	return f.pos, true, errors.New("scan: connection reset")
}

func TestAFailureAskingTheLedgerAcknowledgesNothing(t *testing.T) {
	ctx := context.Background()
	var log []event

	src := &recordingSource{envs: []evidence.Envelope{env(1), env(2), env(3)}, log: &log}
	led := failingAccepted{
		Ledger: ledger.NewMemory(),
		pos:    evidence.Position{Raw: "0/999", Ordinal: 999},
	}

	err := pipeline.New(src, led).Run(ctx)
	if err == nil {
		t.Fatal("Run returned nil after the ledger failed to report what it holds; the " +
			"position it returned alongside that error was never vouched for")
	}
	if !strings.Contains(err.Error(), "connection reset") {
		t.Errorf("the error should carry the ledger's reason: %v", err)
	}
	for _, e := range log {
		if e.kind == "acknowledge" {
			t.Errorf("acknowledged %q despite the ledger failing to answer; WAL would be "+
				"freed on the strength of a position that came with an error", e.id)
		}
	}
}

// An identity collision must be reported as one, distinguishably from a
// transient failure.
//
// Both arms of the error branch used to return byte-identical text, so the
// comment described a distinction the code did not make and deleting the branch
// was an equivalent mutation. The distinction is worth having: a collision means
// the identity scheme is wrong and retrying will never help, while a transient
// failure means retrying is exactly right. A caller that cannot tell them apart
// retries forever against a defect.
func TestAnIdentityCollisionIsReportedAsOne(t *testing.T) {
	ctx := context.Background()
	led := ledger.NewMemory()

	first := env(1)
	if _, err := led.Accept(ctx, first); err != nil {
		t.Fatalf("seeding: %v", err)
	}

	// Same logical identity, different contents.
	clash := env(1)
	clash.TransactionRef = "a-different-transaction"
	clash.Changes[0].Table = "somewhere_else"

	var log []event
	src := &recordingSource{envs: []evidence.Envelope{clash}, log: &log}

	err := pipeline.New(src, led).Run(ctx)
	if err == nil {
		t.Fatal("two different transactions under one logical id were accepted silently")
	}
	if !errors.Is(err, ledger.ErrConflictingEvidence) {
		t.Errorf("err = %v, want it to wrap ErrConflictingEvidence", err)
	}
	if !strings.Contains(err.Error(), "identity is not unique") {
		t.Errorf("the error does not say WHAT went wrong, so a caller cannot tell a "+
			"collision from a transient failure and will retry forever: %v", err)
	}
}

// A RESTART OVER A DURABLE LEDGER MUST STILL MAKE PROGRESS (#153).
//
// The ledger survives the process; the source's idea of what it has emitted
// does not. So on a restart the ledger legitimately holds more than the new
// process has seen, and the two guards that protect this path -- acknowledge
// the LEDGER's position, refuse anything above what this source EMITTED --
// used to contradict each other on the first redelivered transaction:
//
//	acknowledging 0/2B9A1B28 after accepting it: refusing to acknowledge
//	0/2B9A1B28: this source has emitted evidence only up to 0/2B993E10
//
// The run stopped, nothing was confirmed, the slot stayed put, and the next run
// met the same state. Self-sustaining, with pg_wal growing behind it.
func TestARestartOverADurableLedgerStillAcknowledges(t *testing.T) {
	msgs := loadCaptureHex(t, "../../testdata/pgoutput/capture.hex")
	path := filepath.Join(t.TempDir(), "ledger.ndjson")

	// Run 1 consumes everything and the ledger keeps it.
	led1, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	p1 := pipeline.New(pgoutput.NewSource("qw", "1", &countingTransport{msgs: msgs}), led1)
	if err := p1.Run(context.Background()); err != nil && !errors.Is(err, source.ErrEndOfStream) {
		t.Fatalf("run 1: %v", err)
	}
	held, ok, err := led1.Accepted(context.Background(), "qw", "1")
	if err != nil || !ok {
		t.Fatalf("run 1 ledger: ok=%v err=%v", ok, err)
	}
	if err := led1.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Run 2: a fresh process over the same durable ledger, with the server
	// redelivering from the beginning -- which is what a slot that was never
	// confirmed does, and is exactly the state run 1 leaves if it dies between
	// Accept returning and the confirmation reaching the socket.
	led2, err := ledger.OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer led2.Close()

	tr := &countingTransport{msgs: msgs}
	p2 := pipeline.New(pgoutput.NewSource("qw", "1", tr), led2)
	if err := p2.Run(context.Background()); err != nil && !errors.Is(err, source.ErrEndOfStream) {
		t.Fatalf("run 2 stopped: %v\n\nA restart over a ledger that is ahead of the slot must "+
			"still acknowledge. Refusing here leaves the slot where it was, so every later run "+
			"meets the same state and pg_wal grows without bound.", err)
	}

	accepted, duplicate, acked := p2.Stats()
	if duplicate != 5 {
		t.Errorf("run 2 saw %d duplicates and %d fresh; the ledger already held all five",
			duplicate, accepted)
	}
	if acked == 0 {
		t.Fatal("run 2 acknowledged nothing, so the replication slot never advances")
	}

	// And it caught up: the last thing confirmed is what the ledger holds.
	if len(tr.confirmed) == 0 {
		t.Fatal("nothing reached the server")
	}
	if last := tr.lastConfirmed(); last < held.Ordinal {
		t.Errorf("confirmed up to %d but the ledger holds through %d; the slot has not caught up",
			last, held.Ordinal)
	}

	// The cap must never let an acknowledgement run past the evidence. Every
	// position confirmed is one this process actually received.
	commits := commitPositions(t, msgs)
	for i, c := range tr.confirmed {
		if i < len(commits) && c < commits[i] {
			t.Errorf("confirmation %d was %d, before the transaction %d it followed", i, c, commits[i])
		}
	}
}

// The direction the cap must NOT change -- a ledger that is BEHIND the envelope
// in hand, meaning something earlier is still outstanding -- is already covered
// by TestTheAcknowledgedPositionComesFromTheLedger above, which drives exactly
// that shape through laggingLedger. A second test of it would be a duplicate.
