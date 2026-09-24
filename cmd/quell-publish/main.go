// Command quell-publish puts recorded evidence onto the dbwatch event bus.
//
// It is the producer half of the integration: envelopes in, DBWatchEvents out,
// one per row change, tagged so a consumer can tell a complete transaction from
// the remains of one. A platform connector publishing the same events would be
// indistinguishable, which is the point -- Quell reads the bus and never learns
// which engine produced what.
//
// It reads NDJSON rather than streaming from PostgreSQL directly, and that is a
// scope decision rather than a limitation of the design. internal/pgoutput
// already produces envelopes from a live slot; joining it to this is small, and
// deliberately not done here so that publishing can be exercised over recorded
// evidence, where the same input gives the same events every time.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

func main() {
	url := flag.String("bus", "", "redis URL to publish to, e.g. redis://localhost:6379/0")
	sourceDB := flag.String("source-db", "", "source database id; names the stream, and must match what the consumer reads")
	quiet := flag.Bool("quiet", false, "publish without reporting progress")
	ping := flag.Bool("ping", false, "check the bus is reachable and exit, publishing nothing")
	flag.Parse()

	if *url == "" || *sourceDB == "" {
		fail("both -bus and -source-db are required; without them there is no stream to name")
	}

	transport, err := bus.NewRedis(bus.RedisOptions{URL: *url, SourceDBID: *sourceDB})
	if err != nil {
		fail("%v", err)
	}
	defer transport.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// REACHABILITY BEFORE STDIN, and -ping before either.
	//
	// The order is the whole point. A preflight built on "run it with empty
	// input and see what it says" tested nothing at all, because the
	// no-transactions check came first and printed the same message against a
	// broker that was not running. Now an unreachable bus fails as an
	// unreachable bus, whatever is on stdin.
	if err := transport.Ping(ctx); err != nil {
		fail("%v", err)
	}
	if *ping {
		if !*quiet {
			fmt.Fprintf(os.Stderr, "bus reachable, stream %s\n", transport.Stream())
		}
		return
	}

	envelopes, err := evidence.ReadNDJSON(os.Stdin)
	if err != nil {
		fail("reading evidence: %v", err)
	}
	if len(envelopes) == 0 {
		// The same rule the verdict command follows: publishing nothing
		// successfully is indistinguishable from a broken capture, and the
		// consumer downstream would wait forever without knowing why.
		fail("the input held no transactions; there is nothing to publish")
	}

	rows := 0
	for i, env := range envelopes {
		if env.CountsOnly != nil {
			// The bus carries one event per row, and a counts-only
			// transaction has no rows to send: encoded, it would vanish
			// without an error (invariant 6). Only an agent's ledger holds
			// one, and an agent's ledger is not published.
			fail("transaction %d of %d (%s) is recorded as counts only, which the bus's row events cannot carry",
				i+1, len(envelopes), env.TransactionRef)
		}
		events := bus.Encode(env)
		if err := transport.Publish(ctx, events); err != nil {
			// Named precisely. A transaction published in part is one the
			// consumer will refuse, and knowing which one is the difference
			// between resuming and starting again.
			fail("publishing transaction %d of %d (%s): %v", i+1, len(envelopes), env.TransactionRef, err)
		}
		rows += len(events)
	}

	if !*quiet {
		fmt.Fprintf(os.Stderr, "published %d transactions, %d row events to %s\n",
			len(envelopes), rows, transport.Stream())
	}
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell-publish: "+format+"\n", args...)
	os.Exit(1)
}
