package dbwatch

import (
	"context"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Collected is what one bounded read of a bus produced.
//
// The counts travel with the envelopes rather than being logged and forgotten,
// because a verdict computed over a partial read is a measurement of what
// survived, and the caller has to be able to say so.
type Collected struct {
	Envelopes []evidence.Envelope

	// Events is how many row events were consumed, whether or not they
	// completed a transaction.
	Events int

	// Refused and Disordered carry the Source's counters at the end of the read.
	Refused    int
	Disordered int

	// Incomplete is true when events were consumed but no transaction
	// completed. It distinguishes "the stream was empty" from "the stream was
	// read from partway through", which look identical in an envelope count.
	Incomplete bool
}

// CollectUntilIdle reads a bus until it has been quiet for idle, then stops.
//
// A bus has no end, so something has to decide when a window closes. For a run
// that produces one verdict over one window that decision is "nothing more has
// arrived for a while" -- and the subtlety is what "arrived" counts.
//
// IDLE IS MEASURED IN EVENTS, NOT IN COMPLETED TRANSACTIONS. A transaction is
// emitted only when its last event lands, so a timer watching envelopes sees
// nothing while a large one streams in. Measured: one destructive transaction
// of 17,945 rows outlasted a two-second window, the timer fired mid-transaction,
// and the run reported "no transactions" over a table that had just been
// emptied. It had also acknowledged what it consumed, so the next read saw the
// remainder without its opening and refused it -- one truncated read poisoning
// that transaction permanently.
func CollectUntilIdle(ctx context.Context, consumer bus.Consumer, sourceID string, idle time.Duration, opts ...Option) (Collected, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	watched := &activityConsumer{inner: consumer}
	src := New(sourceID, watched, opts...)
	envs, errs := src.Envelopes(ctx)

	var got []evidence.Envelope
	watched.touch()

	// A ticker rather than a resettable timer: the thing being watched is a
	// timestamp another goroutine writes, so asking "how long since?" beats
	// trying to keep a timer in step with it.
	tick := time.NewTicker(sane(idle / 4))
	defer tick.Stop()

	for {
		select {
		case env, ok := <-envs:
			if !ok {
				return collected(got, watched, src), nil
			}
			got = append(got, env)

		case err, ok := <-errs:
			if ok && err != nil {
				return Collected{}, err
			}

		case <-tick.C:
			if time.Since(watched.last()) < idle {
				continue
			}
			cancel()
			return collected(got, watched, src), nil

		case <-ctx.Done():
			return collected(got, watched, src), nil
		}
	}
}

func sane(d time.Duration) time.Duration {
	if d < time.Millisecond {
		return time.Millisecond
	}
	return d
}

func collected(envs []evidence.Envelope, a *activityConsumer, s *Source) Collected {
	n := a.count()
	return Collected{
		Envelopes:  envs,
		Events:     n,
		Refused:    s.Refused(),
		Disordered: s.Disordered(),
		Incomplete: len(envs) == 0 && n > 0,
	}
}

// activityConsumer passes events through and records that they arrived, so a
// window can close on silence rather than on a transaction boundary.
type activityConsumer struct {
	inner bus.Consumer

	mu     sync.Mutex
	stamp  time.Time
	events int
}

func (a *activityConsumer) touch() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stamp = time.Now()
}

func (a *activityConsumer) last() time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stamp
}

func (a *activityConsumer) count() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.events
}

func (a *activityConsumer) Events(ctx context.Context) (<-chan bus.Event, <-chan error) {
	in, errs := a.inner.Events(ctx)
	out := make(chan bus.Event)
	go func() {
		defer close(out)
		for ev := range in {
			a.mu.Lock()
			a.stamp, a.events = time.Now(), a.events+1
			a.mu.Unlock()
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errs
}

func (a *activityConsumer) Close() error { return a.inner.Close() }
