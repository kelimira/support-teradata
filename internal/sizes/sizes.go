// Package sizes reads table sizes from a customer's database.
//
// Every proportion the rules compute ("95% of this table was deleted") needs a
// denominator, and a dropped partition, which the replication stream never
// carries, can only be seen as a table that shrank with no event to explain
// it. Both come from here.
//
// Sizes are the planner's estimates, pg_class.reltuples, and that is a choice.
// An exact count is a full scan, which is not something to run against a
// production database on a timer. pg_stat_user_tables.n_live_tup is the other
// cheap number, and the comment on rules.Config.SizesAreCounts records it
// reading 1000 and then 2000 for the same untouched table seconds apart,
// while reltuples held steady.
//
// Only published tables are sampled. A table outside the publication sends no
// changes, so nothing here would ever be compared against it.
package sizes

import (
	"context"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgconn"
)

// sizesQuery returns one row per published table: qualified name, estimate.
//
// reltuples is -1 for a table that has never been vacuumed or analysed
// (PostgreSQL 14 and later). That is "unknown", not "empty", and it is left
// out of the result so the rules see no size at all and answer undecidable,
// where a size of zero would have them divide by it.
const sizesQuery = `
SELECT n.nspname || '.' || c.relname, c.reltuples::bigint::text
FROM pg_publication_tables p
JOIN pg_namespace n ON n.nspname = p.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
WHERE p.pubname = $1 AND c.reltuples >= 0`

// Querier runs the query. *pgconn.PgConn satisfies it through Conn.
type Querier interface {
	Sizes(ctx context.Context, publication string) ([][2]string, error)
}

// Conn adapts a plain (non-replication) connection.
type Conn struct {
	PG *pgconn.PgConn
}

// Sizes runs sizesQuery.
func (c Conn) Sizes(ctx context.Context, publication string) ([][2]string, error) {
	res := c.PG.ExecParams(ctx, sizesQuery, [][]byte{[]byte(publication)}, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, res.Err
	}
	out := make([][2]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) != 2 {
			return nil, fmt.Errorf("size query returned %d columns, want 2", len(row))
		}
		out = append(out, [2]string{string(row[0]), string(row[1])})
	}
	return out, nil
}

// Sample returns the estimated row count of every published table whose size
// the database knows, keyed "schema.table".
func Sample(ctx context.Context, q Querier, publication string) (map[string]int, error) {
	rows, err := q.Sizes(ctx, publication)
	if err != nil {
		return nil, fmt.Errorf("sample table sizes for publication %q: %w", publication, err)
	}
	out := make(map[string]int, len(rows))
	for _, row := range rows {
		n, err := strconv.ParseInt(row[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("size of %s: %w", row[0], err)
		}
		if n < 0 {
			continue
		}
		out[row[0]] = int(n)
	}
	return out, nil
}
