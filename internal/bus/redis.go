package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// StreamPrefix is where the platform publishes. Matched exactly, because the
// point of this transport is to share a bus rather than to have one.
const StreamPrefix = "dbwatch:events"

// maxStreamLen caps a stream, as the platform's own publisher does.
//
// It trims the OLDEST entries and tells nobody -- measured in
// docs/design/integration.md 12.6.2. Quell cannot make the bus stop doing this,
// so it does the next best thing: the reassembler refuses a transaction whose
// front was trimmed away, which turns silent loss into a refusal that is
// counted. The cap is matched rather than raised so that a Quell publisher and
// a platform publisher behave identically on one stream.
const maxStreamLen = 100_000

// Redis is a Publisher and a Consumer over Redis Streams.
//
// # Two of the platform's measured defects are fixed here, not inherited
//
// Its consumer group is created at "$", so the group sees only entries
// published AFTER it first exists -- a workload started before the consumer is
// invisible, which is a demo landmine and a production one. This creates the
// group at "0": the first start reads everything the stream still holds, and
// later starts resume where the group left off, because "0" applies at group
// creation only.
//
// Nothing in the platform ever reclaims a pending entry -- no XAUTOCLAIM, no
// XPENDING sweep -- so a consumer that dies strands up to a whole read batch
// PERMANENTLY, including entries it was never handed (issue #116). This claims
// them back on startup.
//
// # What is NOT fixed, and why
//
// The acknowledgement is still early. An entry is acked once it has been handed
// to the reader, not once its evidence is durable, so a crash between the two
// loses it. That is deliberate rather than overlooked: THERE IS NOWHERE DURABLE
// TO HAVE PUT IT. The ledger is in memory (#102), so an ack that waited for
// durability would be waiting for something that does not exist. Tightening
// this is a follow-up to #102, not a thing to do before it.
type Redis struct {
	client   *redis.Client
	stream   string
	group    string
	consumer string

	closeOnce sync.Once
}

// RedisOptions configures a Redis transport.
type RedisOptions struct {
	// URL is a redis:// or rediss:// connection string.
	URL string

	// SourceDBID names the stream, matching the platform's per-source layout.
	SourceDBID string

	// Group is the consumer group. Quell must use its OWN group with a single
	// consumer: a group distributes entries across its consumers, so two Quell
	// replicas would each see a subset and neither would see commit order.
	// See docs/design/integration.md 12.6.1.
	Group string

	// Consumer names this reader within the group.
	Consumer string
}

// NewRedis connects to Redis. It does not create the consumer group; that
// happens on the first read, so a publisher never creates one it will not use.
func NewRedis(opts RedisOptions) (*Redis, error) {
	if opts.URL == "" {
		return nil, errors.New("redis: no URL")
	}
	if opts.SourceDBID == "" {
		return nil, errors.New("redis: no source db id, so there is no stream to name")
	}
	parsed, err := redis.ParseURL(opts.URL)
	if err != nil {
		return nil, fmt.Errorf("redis: %w", err)
	}

	// The client's own logger writes connection failures straight to stderr,
	// once per retry, in a format that belongs to a library rather than to
	// this program. The errors are returned as well, so silencing the log
	// loses nothing except a wall of text in front of the real message -- and
	// a CLI whose failure is buried in retry noise is a CLI people misread.
	redis.SetLogger(discardLogger{})
	if opts.Group == "" {
		opts.Group = "quell"
	}
	if opts.Consumer == "" {
		opts.Consumer = "quell-0"
	}
	return &Redis{
		client:   redis.NewClient(parsed),
		stream:   StreamPrefix + ":" + opts.SourceDBID,
		group:    opts.Group,
		consumer: opts.Consumer,
	}, nil
}

// Stream is the key this transport reads and writes.
func (r *Redis) Stream() string { return r.stream }

// Ping reports whether Redis is reachable, so a caller can fail at startup
// rather than discovering it mid-stream.
func (r *Redis) Ping(ctx context.Context) error {
	if err := r.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis at %s: %w", r.stream, err)
	}
	return nil
}

// Publish sends a transaction's events in order.
//
// One XADD each, in sequence, because the events of a transaction must stay
// contiguous and ordered. A pipeline would be faster and would also let a
// partial batch land on a connection error with no way to say which part; the
// reassembler would then refuse the transaction, which is correct but wastes
// the evidence. Sequential means a failure names the event it stopped at.
func (r *Redis) Publish(ctx context.Context, events []Event) error {
	for i, ev := range events {
		body, err := json.Marshal(ev)
		if err != nil {
			return fmt.Errorf("encoding event %d of transaction %q: %w", i, ev.TransactionID, err)
		}
		if err := r.client.XAdd(ctx, &redis.XAddArgs{
			Stream: r.stream,
			MaxLen: maxStreamLen,
			Approx: true,
			Values: map[string]any{"data": string(body)},
		}).Err(); err != nil {
			return fmt.Errorf("publishing event %d of %d for transaction %q: %w",
				i, len(events), ev.TransactionID, err)
		}
	}
	return nil
}

// Events streams from the group, reclaiming anything stranded first.
func (r *Redis) Events(ctx context.Context) (<-chan Event, <-chan error) {
	out := make(chan Event)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		defer close(errs)

		// "0" and not "$": see the type comment. A group created at the tail
		// silently ignores everything already on the stream.
		if err := r.client.XGroupCreateMkStream(ctx, r.stream, r.group, "0").Err(); err != nil &&
			!strings.Contains(err.Error(), "BUSYGROUP") {
			errs <- fmt.Errorf("creating consumer group %q on %s: %w", r.group, r.stream, err)
			return
		}

		if err := r.reclaim(ctx, out); err != nil {
			if ctx.Err() == nil {
				errs <- err
			}
			return
		}

		for {
			if ctx.Err() != nil {
				return
			}
			res, err := r.client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group:    r.group,
				Consumer: r.consumer,
				Streams:  []string{r.stream, ">"},
				Count:    readBatch,
				Block:    blockFor,
			}).Result()
			if errors.Is(err, redis.Nil) {
				continue // nothing new within the block window
			}
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				errs <- fmt.Errorf("reading %s: %w", r.stream, err)
				return
			}
			for _, stream := range res {
				if !r.deliver(ctx, stream.Messages, out) {
					return
				}
			}
		}
	}()

	return out, errs
}

// reclaim takes back entries this group was handed and never acknowledged.
//
// The platform never does this, so a consumer that dies strands up to a whole
// read batch permanently -- including entries it was never handed, because
// XREADGROUP moves a batch into the pending list the moment it reads it. Those
// are transactions nobody will ever see again unless somebody claims them.
func (r *Redis) reclaim(ctx context.Context, out chan<- Event) error {
	start := "0-0"
	for {
		msgs, next, err := r.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   r.stream,
			Group:    r.group,
			Consumer: r.consumer,
			MinIdle:  reclaimAfter,
			Start:    start,
			Count:    readBatch,
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("reclaiming stranded entries on %s: %w", r.stream, err)
		}
		if len(msgs) > 0 && !r.deliver(ctx, msgs, out) {
			return nil
		}
		if next == "0-0" || next == "" {
			return nil
		}
		start = next
	}
}

// deliver hands messages to the reader and acknowledges them. It reports
// whether to keep going.
func (r *Redis) deliver(ctx context.Context, msgs []redis.XMessage, out chan<- Event) bool {
	for _, msg := range msgs {
		raw, ok := msg.Values["data"].(string)
		if !ok {
			// Acknowledged so it is not reclaimed forever. It is not an event
			// and no amount of redelivery will make it one.
			r.client.XAck(ctx, r.stream, r.group, msg.ID)
			continue
		}
		var ev Event
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			r.client.XAck(ctx, r.stream, r.group, msg.ID)
			continue
		}

		select {
		case out <- ev:
			// AFTER the reader has it, never before. The ordering matters even
			// though the guarantee is weak: acking on read would lose entries
			// the reader never saw, which is the platform's own defect.
			r.client.XAck(ctx, r.stream, r.group, msg.ID)
		case <-ctx.Done():
			return false
		}
	}
	return true
}

// Close releases the connection.
func (r *Redis) Close() error {
	var err error
	r.closeOnce.Do(func() { err = r.client.Close() })
	return err
}

const (
	// readBatch is how many entries one read claims. It is also the SIZE OF THE
	// LOSS WINDOW on a crash, since a whole batch enters the pending list when
	// it is read -- smaller than the platform's 100 for that reason, now that
	// the cost of the choice is known.
	readBatch = 32

	// blockFor is how long a read waits before looping, so cancellation is
	// noticed promptly.
	blockFor = 500 * time.Millisecond

	// reclaimAfter is how long an entry must be idle before another consumer
	// takes it. Long enough that a working consumer is never robbed mid-read.
	reclaimAfter = 30 * time.Second
)

type discardLogger struct{}

func (discardLogger) Printf(context.Context, string, ...any) {}
