package bus

import (
	"context"
	"errors"
	"sync"
)

// ErrBusClosed is returned by a closed transport.
var ErrBusClosed = errors.New("bus is closed")

// Memory is an in-process bus: a Publisher and a Consumer over one queue.
//
// It exists so the whole chain -- decoder, publisher, transport, reassembler,
// source -- can be exercised with no broker running and no dependency added. If
// something in that chain is wrong, it is far cheaper to learn it here than
// through Redis, where every failure looks like a connection problem first.
//
// It mirrors the platform's own MemoryBus, which is an asyncio.Queue with a
// maxsize: BLOCKING WHEN FULL RATHER THAN DROPPING. That distinction is the
// whole reason to state a capacity at all. A bus that drops when full loses
// evidence silently, which is the defect this package exists to refuse; a bus
// that blocks pushes back on the producer, which is visible and recoverable.
// The Redis transport cannot make that promise (§12.6.2 measured MAXLEN
// trimming silently), and the difference is worth knowing when choosing one.
type Memory struct {
	events chan Event

	mu     sync.Mutex
	closed bool
}

// NewMemory returns an in-process bus holding at most capacity events before
// Publish blocks.
func NewMemory(capacity int) *Memory {
	if capacity < 1 {
		capacity = 1
	}
	return &Memory{events: make(chan Event, capacity)}
}

// Publish sends a transaction's events in order, blocking while the bus is
// full rather than discarding anything.
func (m *Memory) Publish(ctx context.Context, events []Event) error {
	for _, ev := range events {
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			return ErrBusClosed
		}

		select {
		case m.events <- ev:
		case <-ctx.Done():
			// Reported rather than swallowed. A transaction published in part
			// is exactly what the reassembler is built to refuse, and the
			// caller has to know it happened.
			return ctx.Err()
		}
	}
	return nil
}

// Events streams what was published, in publication order.
func (m *Memory) Events(ctx context.Context) (<-chan Event, <-chan error) {
	out := make(chan Event)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errs)
		for {
			select {
			case ev, ok := <-m.events:
				if !ok {
					return
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	return out, errs
}

// Close ends the stream. Events already published stay readable until drained:
// closing the producer's end is not a reason to destroy evidence the consumer
// has not seen yet.
func (m *Memory) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	m.closed = true
	close(m.events)
	return nil
}
