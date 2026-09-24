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
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// sizesQuery returns one row per published table: qualified name, estimate,
// and when PostgreSQL last computed the estimate.
//
// reltuples is -1 for a table that has never been vacuumed or analysed
// (PostgreSQL 14 and later). That is "unknown", not "empty", and it is left
// out of the result so the rules see no size at all and answer undecidable,
// where a size of zero would have them divide by it.
//
// The third column is the latest of the table's last VACUUM, autovacuum,
// ANALYZE and autoanalyze, the four things that set reltuples, in UTC, or
// empty when none is recorded. It is the moment the estimate describes, and
// it can be long before the moment it is read: after a DELETE of every row,
// reltuples reads the old size until autovacuum or autoanalyze gets to the
// table. A comparison that takes the estimate for the table as it stood when
// sampled reports rows the stream carried as rows that vanished; see
// Estimate.EstimatedAt.
const sizesQuery = `
SELECT n.nspname || '.' || c.relname, c.reltuples::bigint::text,
       COALESCE(to_char(GREATEST(s.last_vacuum, s.last_autovacuum, s.last_analyze, s.last_autoanalyze)
                        AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), '')
FROM pg_publication_tables p
JOIN pg_namespace n ON n.nspname = p.schemaname
JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE p.pubname = $1 AND c.reltuples >= 0`

// Querier runs the query. *pgconn.PgConn satisfies it through Conn.
type Querier interface {
	Sizes(ctx context.Context, publication string) ([][3]string, error)
}

// Conn adapts a plain (non-replication) connection.
type Conn struct {
	PG *pgconn.PgConn
}

// Sizes runs sizesQuery.
func (c Conn) Sizes(ctx context.Context, publication string) ([][3]string, error) {
	res := c.PG.ExecParams(ctx, sizesQuery, [][]byte{[]byte(publication)}, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, res.Err
	}
	out := make([][3]string, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) != 3 {
			return nil, fmt.Errorf("size query returned %d columns, want 3", len(row))
		}
		out = append(out, [3]string{string(row[0]), string(row[1]), string(row[2])})
	}
	return out, nil
}

// Estimate is one sample of table sizes.
type Estimate struct {
	// Rows is the estimated row count of every published table whose size
	// the database knows, keyed "schema.table".
	Rows map[string]int

	// EstimatedAt is when PostgreSQL computed each of those estimates. A
	// relation absent here has no recorded vacuum or analyze, and its
	// estimate's age is unknown.
	EstimatedAt map[string]time.Time
}

// Sample reads the estimated row count of every published table, and when
// each estimate was made.
func Sample(ctx context.Context, q Querier, publication string) (Estimate, error) {
	rows, err := q.Sizes(ctx, publication)
	if err != nil {
		return Estimate{}, fmt.Errorf("sample table sizes for publication %q: %w", publication, err)
	}
	out := Estimate{Rows: make(map[string]int, len(rows)), EstimatedAt: map[string]time.Time{}}
	for _, row := range rows {
		n, err := strconv.ParseInt(row[1], 10, 64)
		if err != nil {
			return Estimate{}, fmt.Errorf("size of %s: %w", row[0], err)
		}
		if n < 0 {
			continue
		}
		out.Rows[row[0]] = int(n)
		if row[2] == "" {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, row[2])
		if err != nil {
			return Estimate{}, fmt.Errorf("estimate time of %s: %w", row[0], err)
		}
		out.EstimatedAt[row[0]] = at
	}
	return out, nil
}
