package replication

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// These cover the three regions an adversarial review found completely
// uncovered: the START_REPLICATION handshake, Close, and concurrency. Twenty
// mutations survived the original suite and every one of them lived here.

// --- the handshake -------------------------------------------------------

type handshake struct {
	sql     string
	sent    bool
	sendErr error
	inbound []pgproto3.BackendMessage
	at      int
	recvErr error
}

func (h *handshake) query(sql string) error {
	h.sql, h.sent = sql, true
	return h.sendErr
}

func (h *handshake) recv(ctx context.Context) (pgproto3.BackendMessage, error) {
	if h.recvErr != nil {
		return nil, h.recvErr
	}
	if h.at >= len(h.inbound) {
		return nil, errors.New("the script ran out; start() is looping")
	}
	m := h.inbound[h.at]
	h.at++
	return m, nil
}

func (h *handshake) run(t *testing.T, opts Options) error {
	t.Helper()
	c := newConn(h.recv, func([]byte) error { return nil }, h.query, func(context.Context) error { return nil })
	return c.start(context.Background(), opts)
}

func opts() Options {
	return Options{Slot: "quell_slot", Publication: "quell_pub"}
}

// A refused handshake reported as success is the worst outcome available here:
// the caller streams nothing and every health signal says fine.
func TestStartFailsWhenTheServerRefuses(t *testing.T) {
	h := &handshake{inbound: []pgproto3.BackendMessage{
		&pgproto3.ErrorResponse{Severity: "ERROR", Code: "42704", Message: "replication slot does not exist"},
	}}
	err := h.run(t, opts())
	if err == nil {
		t.Fatal("start returned nil after the server REFUSED START_REPLICATION; " +
			"the stream would never open and nothing above would know")
	}
	if !strings.Contains(err.Error(), "does not exist") {
		t.Errorf("the error should carry the server's reason: %v", err)
	}
}

func TestStartSucceedsOnlyOnCopyBoth(t *testing.T) {
	h := &handshake{inbound: []pgproto3.BackendMessage{
		&pgproto3.NoticeResponse{Message: "some notice"},
		&pgproto3.CopyBothResponse{},
	}}
	if err := h.run(t, opts()); err != nil {
		t.Fatalf("start: %v", err)
	}
	if h.at != 2 {
		t.Errorf("start consumed %d messages; it must read past the notice and stop at "+
			"CopyBothResponse", h.at)
	}
}

// A notice is not the stream opening, and an unrecognised message is not
// something to step over while waiting for one.
func TestStartRefusesToProceedOnAnythingElse(t *testing.T) {
	for name, msg := range map[string]pgproto3.BackendMessage{
		"a data row":        &pgproto3.DataRow{Values: [][]byte{[]byte("x")}},
		"a ready-for-query": &pgproto3.ReadyForQuery{TxStatus: 'I'},
		"a command tag":     &pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")},
	} {
		h := &handshake{inbound: []pgproto3.BackendMessage{msg, &pgproto3.CopyBothResponse{}}}
		if err := h.run(t, opts()); err == nil {
			t.Errorf("%s: start treated it as part of the handshake and carried on", name)
		}
	}
}

func TestStartSurfacesASendFailure(t *testing.T) {
	h := &handshake{sendErr: errors.New("socket gone"),
		inbound: []pgproto3.BackendMessage{&pgproto3.CopyBothResponse{}}}
	if err := h.run(t, opts()); err == nil {
		t.Error("start ignored a failure to send START_REPLICATION")
	}
}

// StartLSN is the resume mechanism. A version that ignored it passed everything.
func TestStartRequestsTheResumePosition(t *testing.T) {
	for _, tc := range []struct {
		lsn  uint64
		want string
	}{
		{0, "LOGICAL 0/0"},
		{0x16B3748, "LOGICAL 0/16B3748"},
		{0x2_DEADBEEF, "LOGICAL 2/DEADBEEF"},
	} {
		h := &handshake{inbound: []pgproto3.BackendMessage{&pgproto3.CopyBothResponse{}}}
		o := opts()
		o.StartLSN = tc.lsn
		if err := h.run(t, o); err != nil {
			t.Fatalf("start: %v", err)
		}
		if !strings.Contains(h.sql, tc.want) {
			t.Errorf("START_REPLICATION for position %#x did not ask for %q: %s", tc.lsn, tc.want, h.sql)
		}
		if !strings.Contains(h.sql, "quell_slot") || !strings.Contains(h.sql, "quell_pub") {
			t.Errorf("the command names neither the slot nor the publication: %s", h.sql)
		}
	}
}

// The allowlist is tested directly elsewhere. This asserts start actually USES
// it -- without this, the guard could be deleted and the suite stays green.
func TestStartAppliesTheIdentifierGuard(t *testing.T) {
	for name, o := range map[string]Options{
		"slot":        {Slot: "bad slot; SELECT 1", Publication: "quell_pub"},
		"publication": {Slot: "quell_slot", Publication: "bad'pub"},
		"empty slot":  {Slot: "", Publication: "quell_pub"},
	} {
		h := &handshake{inbound: []pgproto3.BackendMessage{&pgproto3.CopyBothResponse{}}}
		if err := h.run(t, o); err == nil {
			t.Errorf("%s: start built SQL from an unchecked identifier", name)
		}
		if h.sent {
			t.Errorf("%s: start sent the command before validating: %s", name, h.sql)
		}
	}
}

// --- Close ---------------------------------------------------------------

func TestCloseIsIdempotentAndClosesTheSocketExactlyOnce(t *testing.T) {
	var closes atomic.Int32
	c := newConn(
		func(ctx context.Context) (pgproto3.BackendMessage, error) { <-ctx.Done(); return nil, ctx.Err() },
		func([]byte) error { return nil },
		func(string) error { return nil },
		func(context.Context) error { closes.Add(1); return nil },
	)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() { defer wg.Done(); _ = c.Close() }()
	}
	wg.Wait()

	if err := c.Close(); err != nil {
		t.Errorf("a later Close returned %v; Close must be safe to call more than once", err)
	}
	// Exactly once, not at-least-once: pgconn's Close closes a channel, and a
	// second concurrent call closes it again and panics.
	if got := closes.Load(); got != 1 {
		t.Errorf("the socket was closed %d times across 17 Close calls, want exactly 1", got)
	}
}

func TestCloseSurfacesAShutdownFailure(t *testing.T) {
	boom := errors.New("could not close the socket")
	c := newConn(
		func(ctx context.Context) (pgproto3.BackendMessage, error) { <-ctx.Done(); return nil, ctx.Err() },
		func([]byte) error { return nil },
		func(string) error { return nil },
		func(context.Context) error { return boom },
	)
	if err := c.Close(); !errors.Is(err, boom) {
		t.Errorf("Close returned %v; a socket that would not close must be reported", err)
	}
}

// After Close, nothing may be received and -- more importantly -- nothing may be
// reported to the server. A closed client that still acknowledges is a client
// telling PostgreSQL to free WAL on behalf of a pipeline that has stopped.
func TestAfterCloseNothingIsReceivedOrAcknowledged(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{xlogData(1, "would be delivered")}}
	c := s.conn()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := c.Next(context.Background()); !errors.Is(err, ErrClosed) {
		t.Errorf("Next after Close returned %v, want ErrClosed", err)
	}
	if err := c.Confirm(context.Background(), 500); !errors.Is(err, ErrClosed) {
		t.Errorf("Confirm after Close returned %v, want ErrClosed", err)
	}
	if len(s.sent) != 0 {
		t.Errorf("a closed connection reported %d position(s) to the server: %v", len(s.sent), s.sent)
	}
}

// pgoutput.Source parks a goroutine in Next and calls Close from another. If
// Close does not wait for that receive to return, it closes the socket out from
// under it -- a confirmed data race against pgconn's connection state.
func TestCloseWaitsForAParkedReceive(t *testing.T) {
	parked := make(chan struct{})
	var receiveFinished atomic.Bool

	c := newConn(
		func(ctx context.Context) (pgproto3.BackendMessage, error) {
			close(parked)
			<-ctx.Done() // a quiet server: nothing arrives until the context ends
			// Stored BEFORE returning, so Next's deferred Done -- and therefore
			// Close's wait -- happens after it. Asserting on a flag set after
			// Next returns would be a race, and would also be wrong: Close is
			// entitled to return the instant the receive finishes.
			receiveFinished.Store(true)
			return nil, ctx.Err()
		},
		func([]byte) error { return nil },
		func(string) error { return nil },
		func(context.Context) error { return nil },
	)

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := c.Next(context.Background()); !errors.Is(err, ErrClosed) {
			t.Errorf("the parked Next returned %v, want ErrClosed", err)
		}
	}()

	<-parked
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !receiveFinished.Load() {
		t.Error("Close returned while a receive was still in flight; the socket would be " +
			"closed underneath it, which races pgconn's connection state")
	}
	<-done
}

func TestNextHonoursCallerCancellation(t *testing.T) {
	c := newConn(
		func(ctx context.Context) (pgproto3.BackendMessage, error) { <-ctx.Done(); return nil, ctx.Err() },
		func([]byte) error { return nil },
		func(string) error { return nil },
		func(context.Context) error { return nil },
	)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()

	if _, err := c.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Next returned %v, want context.Canceled", err)
	}
}

func TestConfirmHonoursCancellationBeforeWriting(t *testing.T) {
	s := &scripted{}
	c := s.conn()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := c.Confirm(ctx, 900); !errors.Is(err, context.Canceled) {
		t.Errorf("Confirm returned %v, want context.Canceled", err)
	}
	if len(s.sent) != 0 {
		t.Errorf("Confirm wrote %v despite a cancelled context", s.sent)
	}
}

// A mid-stream ErrorResponse is how PostgreSQL reports walsender termination and
// administrative cancellation. Skipping it produces a stream that is silently
// short, which downstream is indistinguishable from a quiet database.
func TestAMidStreamErrorIsTerminal(t *testing.T) {
	s := &scripted{inbound: []pgproto3.BackendMessage{
		xlogData(1, "first"),
		&pgproto3.ErrorResponse{Severity: "FATAL", Code: "57P01", Message: "terminating connection"},
		xlogData(2, "must never be reached"),
	}}
	c := s.conn()
	if _, err := c.Next(context.Background()); err != nil {
		t.Fatalf("first Next: %v", err)
	}
	if _, err := c.Next(context.Background()); err == nil {
		t.Fatal("a mid-stream ErrorResponse was skipped")
	}
}

// --- concurrency ---------------------------------------------------------

// mu is this type's central safety claim and nothing exercised it concurrently:
// all three lock removals survived the original suite. Run with -race.
func TestConcurrentNextAndConfirmHoldTheInvariant(t *testing.T) {
	const rounds = 2000

	var mu sync.Mutex
	var seen []uint64
	var highestConfirmed uint64

	c := newConn(
		func(ctx context.Context) (pgproto3.BackendMessage, error) {
			// Honour the context the way a real receive does; without it Next
			// spins on keepalives forever and cancellation cannot reach it.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return keepalive(1<<40, true), nil // always asks for a reply
		},
		func(buf []byte) error {
			body := buf[5:]
			mu.Lock()
			seen = append(seen, uint64(body[1])<<56|uint64(body[2])<<48|uint64(body[3])<<40|
				uint64(body[4])<<32|uint64(body[5])<<24|uint64(body[6])<<16|
				uint64(body[7])<<8|uint64(body[8]))
			mu.Unlock()
			return nil
		},
		func(string) error { return nil },
		func(context.Context) error { return nil },
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Two groups, waited on in order. The readers only stop when the context
	// ends, so waiting on them before cancelling deadlocks -- which it did.
	var readers, writers sync.WaitGroup

	// Readers: every receive is a keepalive demanding a reply, so these hammer
	// answerKeepalive against the confirmed position.
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				if _, err := c.Next(ctx); err != nil {
					return
				}
			}
		}()
	}

	// Writers: advance the confirmed position monotonically.
	for w := range 4 {
		writers.Add(1)
		go func(base uint64) {
			defer writers.Done()
			for i := uint64(1); i <= rounds; i++ {
				lsn := base*rounds + i
				mu.Lock()
				if lsn > highestConfirmed {
					highestConfirmed = lsn
				}
				mu.Unlock()
				if err := c.Confirm(ctx, lsn); err != nil {
					return
				}
			}
		}(uint64(w))
	}

	writers.Wait()
	cancel()
	readers.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(seen) < rounds {
		t.Fatalf("only %d status updates were observed; the test did not exercise anything", len(seen))
	}
	// The keepalives offered 1<<40, which is far above anything confirmed. Not one
	// reply may carry it.
	for _, lsn := range seen {
		if lsn > highestConfirmed {
			t.Fatalf("a status update reported %#x, beyond the highest confirmed position %#x; "+
				"under concurrency the keepalive path escaped the confirmed value", lsn, highestConfirmed)
		}
	}
	t.Logf("%d status updates under concurrent Next and Confirm, none beyond confirmed", len(seen))
}
