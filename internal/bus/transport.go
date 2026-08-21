package bus

import "context"

// Publisher carries a committed transaction's events onto a bus.
//
// Publish takes a whole transaction rather than one event because the events of
// a transaction must stay contiguous and in order: the reassembler tolerates
// interleaving between transactions, but a transport that could reorder within
// one would defeat tx_seq for no reason. Handing it the slice makes that the
// transport's problem to keep rather than the caller's to hope for.
type Publisher interface {
	// Publish sends one transaction's events, in the order given.
	Publish(ctx context.Context, events []Event) error

	// Close releases whatever the publisher holds. Safe to call twice.
	Close() error
}

// Consumer reads events from a bus.
//
// Deliberately NOT symmetrical with Publisher. A publisher is told what to
// send; a consumer is a stream that ends, fails, or is cancelled, and the
// channel pair is how internal/source already expresses that. Making the two
// look alike would mean inventing a batching concept the reassembler does not
// want -- it takes events one at a time and decides for itself where a
// transaction ends.
type Consumer interface {
	// Events streams until the context is cancelled or the stream ends. Both
	// channels are closed on exit. A send on errs is terminal.
	Events(ctx context.Context) (<-chan Event, <-chan error)

	// Close releases whatever the consumer holds. Safe to call twice.
	Close() error
}
