package pgoutput

import (
	"context"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// settlingTransport is a Transport that can advance an idle slot, and records
// the function it was given.
type settlingTransport struct {
	settled func() bool
}

func (t *settlingTransport) Next(context.Context) ([]byte, error)  { return nil, context.Canceled }
func (t *settlingTransport) Confirm(context.Context, uint64) error { return nil }
func (t *settlingTransport) Close() error                          { return nil }
func (t *settlingTransport) SetSettled(f func() bool)              { t.settled = f }

func TestASourceTellsItsTransportWhenNothingIsInFlight(t *testing.T) {
	tr := &settlingTransport{}
	s := NewSource("src", "1", tr)
	if tr.settled == nil {
		t.Fatal("a transport that can advance an idle slot was never told when it is safe to")
	}
	if !tr.settled() {
		t.Fatal("a source that has emitted nothing holds nothing in flight")
	}

	// An envelope has been emitted and not yet acknowledged: it may be in the
	// channel, or in the ledger's hands, and is durable nowhere we know of.
	s.mu.Lock()
	s.emitted = 500
	s.mu.Unlock()
	if tr.settled() {
		t.Fatal("settled while an emitted transaction is unacknowledged: advancing now releases " +
			"write-ahead log for evidence that may never have been stored")
	}

	if err := s.Acknowledge(context.Background(), evidence.Position{Raw: "0/1F4", Ordinal: 500}); err != nil {
		t.Fatal(err)
	}
	if !tr.settled() {
		t.Fatal("everything emitted was acknowledged, and the source still reports evidence in flight")
	}

	// A transaction has begun and not committed: its changes are held in the
	// decoder and nowhere else.
	s.stream.open = &evidence.Envelope{}
	if tr.settled() {
		t.Fatal("settled in the middle of a transaction")
	}
}
