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

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/pgoutput"
	"github.com/kelimira/quell/internal/source"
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
	if err := s.Acknowledge(context.Background(), last); err != nil {
		t.Fatalf("the last emitted position was refused: %v", err)
	}
	if got := tr.sent(); len(got) != 1 || got[0] != last.Ordinal {
		t.Errorf("confirmed %v, expected [%d]", got, last.Ordinal)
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
