// Command quell-sizes samples table sizes into the JSON that cmd/quell reads.
//
// Every proportion Quell computes divides by a table size the change stream
// cannot supply, and until this existed NOTHING IN THE TREE PRODUCED ONE.
// `docs/ARCHITECTURE.md` described a read-only SQL connection for exactly this
// and the connection did not exist; the CLI took sizes as input and left the
// operator to invent them. That is issue #103, and a denominator somebody
// invented is how a wiped table reports as silence.
//
// # Why a separate command
//
// cmd/quell deliberately holds no database connection: "the same NDJSON in
// gives the same finding id out, which is what makes a finding defensible
// months later". Sampling is the one job that must consult the outside world,
// so it lives out here, and what it produces is an ordinary file that replays.
//
// # Why reltuples, measured
//
// `pg_stat_user_tables.n_live_tup` is the obvious choice and it is the wrong
// one. Measured on the demo database it read 40,000 for a table holding 18,890,
// and on a 1,000-row table it read 1,000 and then 2,000 seconds later. A
// denominator twice the truth halves every proportion, and a wiped table then
// lands below the reporting threshold.
//
// `pg_class.reltuples` was correct in both of those measurements, and across
// nine tables of the demo schema it matched an exact count EXACTLY once ANALYZE
// had run. It is also the more useful kind of wrong: it holds the size as of
// the last ANALYZE, and "the size before the destruction" is what a denominator
// means here. Measured, one transaction removing every row:
//
//	after ANALYZE            n_live_tup 1000   reltuples 1000   exact 1000
//	after deleting all 1000  n_live_tup    0   reltuples 1000   exact    0
//
// n_live_tup collapsing to zero is the mechanism behind "the more complete the
// attack, the less the system says".
//
// # What this does NOT settle
//
// The output is an ESTIMATE, and cmd/quell will not accept an estimate as
// grounds for a below-threshold all-clear (see -sizes-counted). That is
// deliberate and it is not fixed here. The lag is also transient rather than
// dependable -- autovacuum eventually ANALYZEs the emptied table and reltuples
// converges on zero too, so a sampler cannot rely on catching it in the act.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("QUELL_PG_DSN"), "PostgreSQL connection string; defaults to $QUELL_PG_DSN")
	schemas := flag.String("schemas", "public", "comma-separated schemas to sample")
	analyze := flag.Bool("analyze", false, "run ANALYZE on each table first, so the estimate is fresh")
	timeout := flag.Duration("timeout", 30*time.Second, "give up after this long")
	flag.Parse()

	if *dsn == "" {
		fail("no -dsn and no QUELL_PG_DSN; there is nothing to sample")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	conn, err := pgx.Connect(ctx, *dsn)
	if err != nil {
		fail("connecting: %v", err)
	}
	defer conn.Close(context.Background())

	list := splitSchemas(*schemas)
	if len(list) == 0 {
		fail("-schemas is empty; there is nothing to sample")
	}

	if *analyze {
		// ANALYZE samples rather than scanning, so it stays cheap on a large
		// table -- and it is what makes reltuples accurate rather than merely
		// available. Measured: exact on nine of nine tables afterwards.
		if err := analyzeSchemas(ctx, conn, list); err != nil {
			fail("%v", err)
		}
	}

	sizes, skipped, err := sample(ctx, conn, list)
	if err != nil {
		fail("%v", err)
	}
	if len(sizes) == 0 {
		// A file that supplies no denominator is worse than none, because it
		// looks like one -- cmd/quell says the same thing when handed one.
		fail("no tables with statistics in %s; a sizes file with nothing in it looks like a denominator and is not one%s",
			*schemas, analyzeHint(*analyze, skipped))
	}

	out, err := json.Marshal(sizes)
	if err != nil {
		fail("encoding: %v", err)
	}
	fmt.Println(string(out))

	fmt.Fprintf(os.Stderr, "sampled %d table(s) from pg_class.reltuples%s\n",
		len(sizes), analyzed(*analyze))
	if len(skipped) > 0 {
		// NEVER silently. reltuples is -1 for a table that was never analyzed,
		// which means "no statistics" and not "no rows" -- emitting it as a
		// size would put a negative denominator into the pipeline, and
		// emitting 0 would claim an empty table.
		sort.Strings(skipped)
		fmt.Fprintf(os.Stderr, "skipped %d table(s) with no statistics (reltuples = -1): %s%s\n",
			len(skipped), strings.Join(skipped, ", "), analyzeHint(*analyze, skipped))
	}
	fmt.Fprintln(os.Stderr, "these are ESTIMATES; quell will not treat them as grounds for an all-clear (see -sizes-counted)")
}

func splitSchemas(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func analyzeSchemas(ctx context.Context, conn *pgx.Conn, schemas []string) error {
	rows, err := conn.Query(ctx, `
		SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname)
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = ANY($1) AND c.relkind = 'r'`, schemas)
	if err != nil {
		return fmt.Errorf("listing tables to analyze: %w", err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			rows.Close()
			return fmt.Errorf("listing tables to analyze: %w", err)
		}
		names = append(names, name)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("listing tables to analyze: %w", err)
	}

	for _, name := range names {
		// The identifier is quoted by the server above, not by this string.
		if _, err := conn.Exec(ctx, "ANALYZE "+name); err != nil {
			return fmt.Errorf("analyzing %s: %w", name, err)
		}
	}
	return nil
}

// sample reads reltuples for every ordinary table in the given schemas, and
// reports which tables had no statistics rather than inventing one for them.
func sample(ctx context.Context, conn *pgx.Conn, schemas []string) (map[string]int64, []string, error) {
	rows, err := conn.Query(ctx, `
		SELECT n.nspname || '.' || c.relname, c.reltuples::bigint
		FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = ANY($1) AND c.relkind = 'r'
		ORDER BY 1`, schemas)
	if err != nil {
		return nil, nil, fmt.Errorf("sampling: %w", err)
	}
	defer rows.Close()

	sizes := map[string]int64{}
	var skipped []string
	for rows.Next() {
		var name string
		var est int64
		if err := rows.Scan(&name, &est); err != nil {
			return nil, nil, fmt.Errorf("sampling: %w", err)
		}
		if est < 0 {
			skipped = append(skipped, name)
			continue
		}
		sizes[name] = est
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("sampling: %w", err)
	}
	return sizes, skipped, nil
}

func analyzed(on bool) string {
	if on {
		return ", after ANALYZE"
	}
	return ""
}

func analyzeHint(on bool, skipped []string) string {
	if on || len(skipped) == 0 {
		return ""
	}
	return " — run with -analyze to give them statistics"
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell-sizes: "+format+"\n", args...)
	os.Exit(1)
}
