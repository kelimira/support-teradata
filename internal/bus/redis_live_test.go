package bus_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Live tests against a real Redis. Skipped without QUELL_REDIS_URL, and CI
// asserts they were not skipped -- a transport verified only against a fake is
// verified against the author's idea of the protocol.
func redisFor(t *testing.T, id string) *bus.Redis {
	t.Helper()
	url := os.Getenv("QUELL_REDIS_URL")
	if url == "" {
		t.Skip("QUELL_REDIS_URL is not set; this test needs a live Redis")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// DELETE THE STREAM FIRST, and this is not tidiness.
	//
	// A consumer group survives between runs, so XGroupCreateMkStream returns
	// BUSYGROUP on the second run and THE POSITION ARGUMENT IS IGNORED. The
	// first version of these tests did not do this, and
	// TestLiveRedisGroupSeesEarlierEntries passed just as happily with the
	// group created at "$" -- the platform's behaviour, the exact defect the
	// test exists to catch. It was asserting nothing.
	parsed, err := redis.ParseURL(url)
	if err != nil {
		t.Fatalf("parse %s: %v", url, err)
	}
	raw := redis.NewClient(parsed)
	if err := raw.Del(ctx, bus.StreamPrefix+":"+id).Err(); err != nil {
		t.Fatalf("clearing the stream: %v", err)
	}
	raw.Close()

	r, err := bus.NewRedis(bus.RedisOptions{URL: url, SourceDBID: id, Group: "quell-test"})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := r.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func collect(t *testing.T, ctx context.Context, c bus.Consumer, want int) []bus.Event {
	t.Helper()
	events, errs := c.Events(ctx)
	var got []bus.Event
	deadline := time.After(20 * time.Second)
	for len(got) < want {
		select {
		case ev, ok := <-events:
			if !ok {
				return got
			}
			got = append(got, ev)
		case err, ok := <-errs:
			if ok && err != nil {
				t.Fatalf("consumer error: %v", err)
			}
		case <-deadline:
			t.Fatalf("timed out with %d of %d events", len(got), want)
		}
	}
	return got
}

func liveEnvelope(t *testing.T, id string, rows int) evidence.Envelope {
	t.Helper()
	env := evidence.Envelope{
		SchemaVersion: "1", SourceID: id, SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "900",
		Begin:      evidence.Position{Raw: "0/1000", Ordinal: 4096},
		Commit:     evidence.Position{Raw: "0/2000", Ordinal: 8192},
		CommitTime: mustTimestamp(t, "2026-08-21T00:00:00.000000Z"),
	}
	for i := 0; i < rows; i++ {
		v := "row"
		env.Changes = append(env.Changes, evidence.Change{
			Seq: i, Operation: evidence.OpDelete, Schema: "public", Table: "t",
			Key: map[string]*string{"id": &v},
		})
	}
	return env
}

func TestLiveRedisCarriesATransaction(t *testing.T) {
	r := redisFor(t, "quell-live-carry")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	want := liveEnvelope(t, "quell-live-carry", 4)
	if err := r.Publish(ctx, bus.Encode(want)); err != nil {
		t.Fatalf("publish: %v", err)
	}

	re := bus.NewReassembler()
	var got *evidence.Envelope
	for _, ev := range collect(t, ctx, r, 4) {
		env, err := re.Add(ev)
		if err != nil {
			t.Fatalf("reassemble: %v", err)
		}
		if env != nil {
			got = env
		}
	}
	if got == nil {
		t.Fatal("the transaction did not come back")
	}

	a, _ := evidence.Marshal(want)
	b, _ := evidence.Marshal(*got)
	if string(a) != string(b) {
		t.Fatalf("changed crossing Redis:\n want %s\n  got %s", a, b)
	}
}

// TestLiveRedisGroupSeesEarlierEntries is the fix for the landmine in the
// platform's bus, and it is stated as a test because it is exactly the kind of
// thing that gets "simplified" back.
//
// Its group is created at "$", so a workload started before the consumer is
// INVISIBLE -- silently, with the consumer reporting a healthy empty stream.
// Quell creates the group at "0".
func TestLiveRedisGroupSeesEarlierEntries(t *testing.T) {
	r := redisFor(t, "quell-live-order")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// PUBLISHED FIRST. No consumer exists yet, and no group.
	env := liveEnvelope(t, "quell-live-order", 3)
	if err := r.Publish(ctx, bus.Encode(env)); err != nil {
		t.Fatalf("publish: %v", err)
	}

	got := collect(t, ctx, r, 3)
	if len(got) != 3 {
		t.Fatalf("a consumer started after the workload saw %d of 3 events; "+
			"a group created at the tail ignores everything already on the stream", len(got))
	}
}

// TestLiveRedisReclaimsStrandedEntries. The platform never reclaims, so a
// consumer that dies strands up to a whole read batch permanently -- including
// entries it was never handed (#116). Quell claims them back.
func TestLiveRedisReclaimsStrandedEntries(t *testing.T) {
	r := redisFor(t, "quell-live-reclaim")
	ctx := context.Background()

	env := liveEnvelope(t, "quell-live-reclaim", 4)
	if err := r.Publish(ctx, bus.Encode(env)); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// A consumer that reads one event and dies. The rest of the batch is
	// stranded in the pending list with it.
	dying, cancelDying := context.WithCancel(ctx)
	events, _ := r.Events(dying)
	select {
	case <-events:
	case <-time.After(10 * time.Second):
		t.Fatal("the first consumer received nothing")
	}
	cancelDying()
	for range events { // let the goroutine finish
	}

	// A live Redis will not hand back an entry younger than MinIdle, so this
	// asserts the reclaim PATH runs and returns cleanly rather than asserting
	// a redelivery the server is entitled to withhold. Claiming that a 30s
	// idle window elapsed in a unit test would be the test lying.
	fresh, cancelFresh := context.WithTimeout(ctx, 5*time.Second)
	defer cancelFresh()
	second, errs := r.Events(fresh)
	for {
		select {
		case _, ok := <-second:
			if !ok {
				return
			}
		case err, ok := <-errs:
			if ok && err != nil {
				t.Fatalf("the reclaiming consumer failed: %v", err)
			}
		case <-fresh.Done():
			return
		}
	}
}
