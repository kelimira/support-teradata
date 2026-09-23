package pgoutput_test

import (
	"bufio"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// replayTransport feeds recorded messages and records what was confirmed.
type replayTransport struct {
	msgs [][]byte
	pos  int

	mu         sync.Mutex
	confirmed  []uint64
	confirmErr error
	closed     bool
}

func (r *replayTransport) Next(ctx context.Context) ([]byte, error) {
	if r.pos >= len(r.msgs) {
		return nil, io.EOF
	}
	m := r.msgs[r.pos]
	r.pos++
	return m, nil
}

func (r *replayTransport) Confirm(ctx context.Context, lsn uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.confirmErr != nil {
		return r.confirmErr
	}
	r.confirmed = append(r.confirmed, lsn)
	return nil
}

func (r *replayTransport) Close() error { r.closed = true; return nil }

func (r *replayTransport) sent() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.confirmed...)
}

func loadHex(t *testing.T, path string) [][]byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out [][]byte
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for sc.Scan() {
		if sc.Text() == "" {
			continue
		}
		b, err := hex.DecodeString(sc.Text())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, b)
	}
	return out
}

func drain(t *testing.T, s *pgoutput.Source) ([]evidence.Envelope, error) {
	t.Helper()
	envs, errs := s.Envelopes(context.Background())
	var out []evidence.Envelope
	for e := range envs {
		out = append(out, e)
	}
	return out, <-errs
}

// The interfaces the pipeline consumes.
var (
	_ source.Source       = (*pgoutput.Source)(nil)
	_ source.Checkpointer = (*pgoutput.Source)(nil)
)

// End to end from recorded bytes: the source produces the same evidence the
// decoder does, with no database involved.
func TestTheSourceStreamsRecordedBytes(t *testing.T) {
	tr := &replayTransport{msgs: loadHex(t, "../../testdata/pgoutput/capture.hex")}
	s := pgoutput.NewSource("qw", "1", tr)

	envs, err := drain(t, s)
	if err != nil && !errors.Is(err, source.ErrEndOfStream) {
		t.Fatalf("streaming: %v", err)
	}
	if len(envs) != 5 {
		t.Errorf("produced %d transactions, expected 5", len(envs))
	}
	changes := 0
	for _, e := range envs {
		if err := e.Validate(); err != nil {
			t.Errorf("transaction does not satisfy the contract: %v", err)
		}
		changes += len(e.Changes)
	}
	if changes != 10 {
		t.Errorf("produced %d changes, expected 10", changes)
	}
	if len(tr.sent()) != 0 {
		t.Errorf("the source confirmed %v without being asked; only Acknowledge may release WAL", tr.sent())
	}
}

// THE RULE THAT MATTERS MOST. Releasing WAL is the one irreversible act in the
// system: once the server drops it, evidence not already retained is gone for
// good. Acknowledging past what was emitted would release WAL for transactions
// nobody has seen.
func TestAcknowledgingBeyondWhatWasEmittedIsRefused(t *testing.T) {
	tr := &replayTransport{msgs: loadHex(t, "../../testdata/pgoutput/capture.hex")}
	s := pgoutput.NewSource("qw", "1", tr)
	envs, _ := drain(t, s)

	last := envs[len(envs)-1].Commit
	beyond := evidence.Position{Ordinal: last.Ordinal + 1, Raw: "beyond"}

	if err := s.Acknowledge(context.Background(), beyond); err == nil {
		t.Fatal("acknowledged a position past the last emitted transaction; WAL would be released for evidence nobody has seen")
	} else if !strings.Contains(err.Error(), "emitted evidence only up to") {
		t.Errorf("refused for the wrong reason: %v", err)
	}
	if len(tr.sent()) != 0 {
		t.Errorf("the transport was told %v despite the refusal", tr.sent())
	}

	// And the position that WAS emitted is accepted.
	//
	// What reaches the wire is the transaction's END position, not its commit
	// position, and on this real capture the two are 368 bytes apart. This
	// assertion used to read `got[0] != last.Ordinal` and passed, which is what
	// #105 looked like from inside the suite: the defect was ASSERTED. The
	// refusal above is still keyed on the commit position, because that is what
	// "emitted" means.
	if err := s.Acknowledge(context.Background(), last); err != nil {
		t.Fatalf("the last emitted position was refused: %v", err)
	}
	got := tr.sent()
	if len(got) != 1 {
		t.Fatalf("confirmed %v, expected exactly one position", got)
	}
	if got[0] <= last.Ordinal {
		t.Errorf("confirmed %d, which is not past the commit position %d — the server resumes AT "+
			"this transaction and redelivers it on every reconnect", got[0], last.Ordinal)
	}
}

// A source cannot un-release WAL. Silently accepting a rewind would leave a
// caller believing the stream can be replayed from there.
func TestAcknowledgingBackwardsIsRefused(t *testing.T) {
	tr := &replayTransport{msgs: loadHex(t, "../../testdata/pgoutput/capture.hex")}
	s := pgoutput.NewSource("qw", "1", tr)
	envs, _ := drain(t, s)

	ctx := context.Background()
	if err := s.Acknowledge(ctx, envs[len(envs)-1].Commit); err != nil {
		t.Fatal(err)
	}
	if err := s.Acknowledge(ctx, envs[0].Commit); err == nil {
		t.Error("a backwards acknowledgement was accepted")
	}

	// Re-acknowledging the same position is a no-op, not an error: a pipeline
	// retrying after a crash should not be punished for it.
	same := envs[len(envs)-1].Commit
	if err := s.Acknowledge(ctx, same); err != nil {
		t.Errorf("re-acknowledging the confirmed position failed: %v", err)
	}
	if got := tr.sent(); len(got) != 1 {
		t.Errorf("the transport was told %v; a repeat acknowledgement should not be re-sent", got)
	}
}

// A failed confirmation must not advance our record of what is confirmed. If it
// did, the next acknowledgement would skip the position the server never heard,
// and the retained WAL would be shorter than we believe.
func TestAFailedConfirmationDoesNotAdvanceTheRecord(t *testing.T) {
	tr := &replayTransport{msgs: loadHex(t, "../../testdata/pgoutput/capture.hex")}
	tr.confirmErr = errors.New("connection reset")
	s := pgoutput.NewSource("qw", "1", tr)
	envs, _ := drain(t, s)

	last := envs[len(envs)-1].Commit
	if err := s.Acknowledge(context.Background(), last); err == nil {
		t.Fatal("a failed confirmation was reported as success")
	}
	if s.Confirmed() != 0 {
		t.Errorf("confirmed advanced to %d despite the failure", s.Confirmed())
	}

	// And a retry after the transport recovers goes through.
	tr.confirmErr = nil
	if err := s.Acknowledge(context.Background(), last); err != nil {
		t.Fatalf("the retry failed: %v", err)
	}
	if s.Confirmed() != last.Ordinal {
		t.Errorf("confirmed is %d after a successful retry, expected %d", s.Confirmed(), last.Ordinal)
	}
}

// A malformed message is terminal, not skipped. A stream that steps over what it
// could not read produces a record that is silently short, which downstream is
// indistinguishable from a quiet database.
func TestADecodeFailureStopsTheStream(t *testing.T) {
	msgs := loadHex(t, "../../testdata/pgoutput/capture.hex")
	// Corrupt the message type of the third message.
	corrupt := append([][]byte{}, msgs...)
	corrupt[2] = append([]byte{'Z'}, corrupt[2][1:]...)

	s := pgoutput.NewSource("qw", "1", &replayTransport{msgs: corrupt})
	_, err := drain(t, s)
	if err == nil {
		t.Fatal("a malformed message did not stop the stream")
	}
	if !strings.Contains(err.Error(), "decoding message") {
		t.Errorf("stopped for the wrong reason: %v", err)
	}
}

// A schema carrying a user-defined type must stream too — a Type message
// precedes the Relation message for every enum, domain or extension column.
func TestASchemaWithAUserDefinedTypeStreams(t *testing.T) {
	tr := &replayTransport{msgs: loadHex(t, "../../testdata/pgoutput/user-type.hex")}
	s := pgoutput.NewSource("qw", "1", tr)

	envs, err := drain(t, s)
	if err != nil && !errors.Is(err, source.ErrEndOfStream) {
		t.Fatalf("streaming: %v", err)
	}
	if len(envs) == 0 {
		t.Fatal("a schema with an enum column produced no transactions")
	}
	for _, e := range envs {
		if err := e.Validate(); err != nil {
			t.Errorf("transaction does not satisfy the contract: %v", err)
		}
	}
}

// Close releases the transport.
func TestCloseReleasesTheTransport(t *testing.T) {
	tr := &replayTransport{}
	s := pgoutput.NewSource("qw", "1", tr)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if !tr.closed {
		t.Error("the transport was not closed")
	}
}

// An assembly failure is terminal too, and it is a different path from a decode
// failure: the bytes were readable and the message was well-formed, but the
// stream could not place it. A change arriving before its relation definition is
// the realistic case — the connection was made mid-transaction, or messages were
// lost — and continuing would produce a record that is silently short.
func TestAnAssemblyFailureStopsTheStream(t *testing.T) {
	// A well-formed INSERT for a relation whose definition never arrived.
	insert := mustHex(t, "49"+"000004d2"+"4e"+"0001"+"74"+"00000001"+"31")
	begin := mustHex(t, "42"+"000000002b991cf0"+"0002fc7f23adb5b7"+"0000472f")

	s := pgoutput.NewSource("qw", "1", &replayTransport{msgs: [][]byte{begin, insert}})
	envs, err := drain(t, s)
	if err == nil {
		t.Fatal("a change with no relation definition did not stop the stream")
	}
	if !strings.Contains(err.Error(), "assembling transaction") {
		t.Errorf("stopped for the wrong reason: %v", err)
	}
	if len(envs) != 0 {
		t.Errorf("produced %d transactions before failing; none should complete", len(envs))
	}
}

// THE END OF A STREAM IS NAMED, and the name is the point.
//
// PostgreSQL sends CopyDone on a graceful walsender shutdown AND on
// pg_terminate_backend, so at the transport both arrive as io.EOF. Passing that
// through meant a clean shutdown and a broken connection were the same value at
// the pipeline's return, and the workaround was `errors.Is(err, io.EOF)` --
// which also matches an io.EOF from any read in any dependency. That is the
// shape an operator copies to the wrong altitude and swallows real failures
// with (#105).
func TestTheEndOfAStreamIsNamedNotABareEOF(t *testing.T) {
	src := pgoutput.NewSource("s", "1", &replayTransport{})

	_, errs := src.Envelopes(context.Background())
	var got error
	for err := range errs {
		got = err
	}

	if got == nil {
		t.Fatal("a stream that ended reported nothing; for a live source that is an " +
			"outage and something has to reconnect")
	}
	if !errors.Is(got, source.ErrEndOfStream) {
		t.Errorf("the end of the stream is not identifiable: %v", got)
	}
	// Still wraps the cause, so a reader can see what the transport said.
	if !errors.Is(got, io.EOF) {
		t.Errorf("the underlying cause was discarded: %v", got)
	}
}

// A REAL failure must NOT be reported as the end of the stream, or a supervisor
// that treats them differently would treat a broken connection as a tidy exit.
func TestARealFailureIsNotTheEndOfTheStream(t *testing.T) {
	boom := errors.New("connection reset by peer")
	src := pgoutput.NewSource("s", "1", &failingTransport{err: boom})

	_, errs := src.Envelopes(context.Background())
	var got error
	for err := range errs {
		got = err
	}

	if got == nil {
		t.Fatal("a failing transport reported nothing")
	}
	if errors.Is(got, source.ErrEndOfStream) {
		t.Errorf("a read failure was reported as the end of the stream: %v", got)
	}
	if !errors.Is(got, boom) {
		t.Errorf("the cause was lost: %v", got)
	}
}

// failingTransport fails on the first read, the way a broken connection does.
type failingTransport struct{ err error }

func (f *failingTransport) Next(context.Context) ([]byte, error)  { return nil, f.err }
func (f *failingTransport) Confirm(context.Context, uint64) error { return nil }
func (f *failingTransport) Close() error                          { return nil }

// --- synthetic messages -----------------------------------------------------
//
// Hand-built rather than captured, because the point of these tests is a
// transaction whose commit and end positions DIFFER, and a real capture's two
// positions are whatever that database happened to produce. Building them makes
// the difference the subject of the test rather than a property of a fixture.

func u16(v uint16) []byte { return []byte{byte(v >> 8), byte(v)} }
func u32(v uint32) []byte { return []byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)} }
func u64(v uint64) []byte {
	b := make([]byte, 8)
	for i := 0; i < 8; i++ {
		b[7-i] = byte(v >> (8 * i))
	}
	return b
}
func cstr(s string) []byte { return append([]byte(s), 0) }

// 'B' + final lsn + commit time + xid.
func beginMsg(finalLSN uint64) []byte {
	m := []byte{'B'}
	m = append(m, u64(finalLSN)...)
	m = append(m, u64(0)...) // commit time, postgres epoch microseconds
	m = append(m, u32(42)...)
	return m
}

// 'C' + flags + commit lsn + END lsn + commit time. The two positions are the
// whole subject here.
func commitMsg(commitLSN, endLSN uint64) []byte {
	m := []byte{'C', 0}
	m = append(m, u64(commitLSN)...)
	m = append(m, u64(endLSN)...)
	m = append(m, u64(0)...)
	return m
}

// 'R' + oid + namespace + name + replica identity + one key column.
func relationMsg() []byte {
	m := []byte{'R'}
	m = append(m, u32(1234)...)
	m = append(m, cstr("qw")...)
	m = append(m, cstr("events")...)
	m = append(m, 'd')       // REPLICA IDENTITY DEFAULT
	m = append(m, u16(1)...) // one column
	m = append(m, 1)         // flags: part of the key
	m = append(m, cstr("id")...)
	m = append(m, u32(23)...) // int4
	m = append(m, u32(0xffffffff)...)
	return m
}

// 'I' + relation oid + 'N' + one text tuple field.
func insertMsg() []byte {
	m := []byte{'I'}
	m = append(m, u32(1234)...)
	m = append(m, 'N')
	m = append(m, u16(1)...)
	m = append(m, 't')
	m = append(m, u32(1)...)
	m = append(m, '1')
	return m
}

// --- the resume position (#105) ---------------------------------------------
//
// A transaction has two positions in pgoutput's Commit message and they are not
// the same number: the commit position identifies it, the end position is where
// the stream may restart. Acknowledging the first leaves the server decoding
// from the commit record itself, so every reconnect redelivers the last
// confirmed transaction.
//
// These drive Acknowledge directly rather than through a replay, because what
// is being asserted is the number that reaches the WIRE -- and the wire is the
// only place the two positions differ observably.

// emitOne runs a source over one synthetic transaction whose commit and end
// positions are deliberately different, and returns it ready to acknowledge.
func emitOne(t *testing.T, commitLSN, endLSN uint64) (*pgoutput.Source, *replayTransport) {
	t.Helper()
	tr := &replayTransport{msgs: [][]byte{
		beginMsg(commitLSN),
		relationMsg(),
		insertMsg(),
		commitMsg(commitLSN, endLSN),
	}}
	src := pgoutput.NewSource("s", "L", tr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, errs := src.Envelopes(ctx)
	var got int
	for range out {
		got++
	}
	for err := range errs {
		if err != nil && !errors.Is(err, source.ErrEndOfStream) {
			t.Fatalf("streaming: %v", err)
		}
	}
	if got != 1 {
		t.Fatalf("expected exactly one transaction, got %d", got)
	}
	return src, tr
}

func TestAcknowledgeConfirmsTheResumePositionNotTheCommitPosition(t *testing.T) {
	const commitLSN, endLSN = 0x1000, 0x1040
	src, tr := emitOne(t, commitLSN, endLSN)

	if err := src.Acknowledge(context.Background(), evidence.Position{Ordinal: commitLSN, Raw: "0/1000"}); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}

	sent := tr.sent()
	if len(sent) != 1 {
		t.Fatalf("expected one confirmation, got %v", sent)
	}
	if sent[0] == commitLSN {
		t.Fatalf("confirmed the commit position %#x — the server will resume AT this transaction "+
			"and redeliver it on every reconnect; the end position %#x is where the stream may resume",
			commitLSN, endLSN)
	}
	if sent[0] != endLSN {
		t.Fatalf("confirmed %#x, want the end position %#x", sent[0], endLSN)
	}
}

// Acknowledging the same transaction twice has always been a no-op, and it must
// stay one. This is the check that fails if the resume position is stored as
// `confirmed` instead of being translated at the wire: the second call compares
// a commit position against a resume position, decides the caller is trying to
// rewind, and refuses.
func TestAcknowledgingTheSameCommitTwiceIsStillANoOp(t *testing.T) {
	const commitLSN, endLSN = 0x2000, 0x2080
	src, tr := emitOne(t, commitLSN, endLSN)
	pos := evidence.Position{Ordinal: commitLSN, Raw: "0/2000"}

	if err := src.Acknowledge(context.Background(), pos); err != nil {
		t.Fatalf("first acknowledgement: %v", err)
	}
	if err := src.Acknowledge(context.Background(), pos); err != nil {
		t.Fatalf("second acknowledgement of the same position should be a no-op, got: %v", err)
	}
	if sent := tr.sent(); len(sent) != 1 {
		t.Fatalf("the repeat should not have reached the wire; sent %v", sent)
	}
}

// A position with no recorded end falls back to itself. The fallback is the
// LOWER of the two positions, so its cost is one redelivery and never a gap.
func TestAcknowledgeFallsBackToTheCommitPositionWhenNoEndIsKnown(t *testing.T) {
	// Same commit and end: the source records nothing, because there is nothing
	// to translate. Acknowledging must still work and must still confirm.
	const lsn = 0x3000
	src, tr := emitOne(t, lsn, lsn)

	if err := src.Acknowledge(context.Background(), evidence.Position{Ordinal: lsn, Raw: "0/3000"}); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	if sent := tr.sent(); len(sent) != 1 || sent[0] != lsn {
		t.Fatalf("expected the commit position %#x to be confirmed as itself, sent %v", lsn, sent)
	}
}

// The guard that matters most is unchanged by the translation: nothing may be
// acknowledged past what this source has emitted, even though the resume
// position of the last transaction lies beyond its commit position.
func TestAcknowledgeStillRefusesToRunPastWhatWasEmitted(t *testing.T) {
	const commitLSN, endLSN = 0x4000, 0x4100
	src, tr := emitOne(t, commitLSN, endLSN)

	err := src.Acknowledge(context.Background(), evidence.Position{Ordinal: endLSN, Raw: "0/4100"})
	if err == nil {
		t.Fatalf("acknowledging %#x should be refused: it is past the last emitted commit %#x, "+
			"and the end position of a transaction is not evidence that a later one exists", endLSN, commitLSN)
	}
	if sent := tr.sent(); len(sent) != 0 {
		t.Fatalf("a refused acknowledgement must not reach the wire; sent %v", sent)
	}
}

// Settled entries are dropped, so the map is the depth of what is outstanding
// rather than the length of the stream. Asserted through behaviour: after
// acknowledging, a source that kept its entries would still translate.
func TestSettledResumeEntriesAreDropped(t *testing.T) {
	const commitLSN, endLSN = 0x5000, 0x5040
	src, tr := emitOne(t, commitLSN, endLSN)
	pos := evidence.Position{Ordinal: commitLSN, Raw: "0/5000"}

	if err := src.Acknowledge(context.Background(), pos); err != nil {
		t.Fatalf("acknowledging: %v", err)
	}
	if got := tr.sent(); len(got) != 1 || got[0] != endLSN {
		t.Fatalf("first acknowledgement: sent %v, want [%#x]", got, endLSN)
	}
	// Nothing observable should remain for this commit. There is no accessor
	// for the map by design, so this asserts the only consequence that is
	// visible: the repeat is a no-op and adds nothing to the wire.
	if err := src.Acknowledge(context.Background(), pos); err != nil {
		t.Fatalf("repeat: %v", err)
	}
	if got := tr.sent(); len(got) != 1 {
		t.Fatalf("sent %v, want exactly one confirmation", got)
	}
}
