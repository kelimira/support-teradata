package edscan

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

const maxCell = 8 << 10
const maxColumns = 64

// Discover consults catalogs only. Estimates are never COUNT(*) or ANALYZE.
// Leaf partitions appear individually so selecting a parent cannot double scan them.
func Discover(ctx context.Context, conn *pgx.Conn) ([]Table, error) {
	rows, err := conn.Query(ctx, `SELECT c.oid::text,n.nspname,c.relname,
 CASE WHEN c.reltuples<0 THEN NULL ELSE c.reltuples::bigint END,
 pg_total_relation_size(c.oid), has_table_privilege(c.oid,'SELECT')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema')
 AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname,c.relname LIMIT 5001`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tables := []Table{}
	for rows.Next() {
		var t Table
		if err = rows.Scan(&t.ID, &t.Schema, &t.Name, &t.Rows, &t.Bytes, &t.Readable); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	if len(tables) > 5000 {
		return nil, errors.New("more than 5000 tables; narrow this database before discovery")
	}
	return tables, rows.Err()
}

// PostgresEngine scans through one ordinary connection the caller owns.
type PostgresEngine struct{ conn *pgx.Conn }

func NewPostgres(conn *pgx.Conn) *PostgresEngine                        { return &PostgresEngine{conn: conn} }
func (e *PostgresEngine) Discover(ctx context.Context) ([]Table, error) { return Discover(ctx, e.conn) }
func (e *PostgresEngine) Close(context.Context) error                  { return nil }

func runTxCommand(ctx context.Context, tx pgx.Tx, sql string, args ...any) error {
	run := tx.Exec; _, err := run(ctx, sql, args...); return err
}

// Open uses a read-only consistent snapshot. The hard deadline of the caller's
// context bounds snapshot age, locks, and interference with vacuum.
func (e *PostgresEngine) Open(ctx context.Context, _ Work) (Session, error) {
	tx, err := e.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	s := &pgSession{tx: tx}
	if err = runTxCommand(ctx, tx, `SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='250ms'; SET LOCAL idle_in_transaction_session_timeout='90s'; SET LOCAL max_parallel_workers_per_gather=0; SET LOCAL work_mem='1MB'; SET LOCAL row_security=on; SET LOCAL bytea_output='hex'`); err != nil {
		s.Abort()
		return nil, err
	}
	var snapshot time.Time
	if err = tx.QueryRow(ctx, `SELECT transaction_timestamp(), pg_current_snapshot()::text`).Scan(&snapshot, new(string)); err != nil {
		s.Abort()
		return nil, err
	}
	s.snapshot = snapshot
	return s, nil
}

type pgSession struct {
	tx       pgx.Tx
	snapshot time.Time
}

func (s *pgSession) Consistency() string    { return "snapshot" }
func (s *pgSession) SnapshotAt() *time.Time { t := s.snapshot; return &t }
func (s *pgSession) Now(ctx context.Context) (t time.Time, err error) {
	err = s.tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&t)
	return
}
func (s *pgSession) Finish(ctx context.Context) error { return s.tx.Commit(ctx) }
func (s *pgSession) Abort() {
	c, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	_ = s.tx.Rollback(c) // Rollback after Commit returns an error that does not matter here.
}

func (s *pgSession) Table(ctx context.Context, table Table) (TableReader, error) {
	// Check identity again inside the snapshot. A dropped/recreated table is not its old OID.
	var oid string
	var rls bool
	err := s.tx.QueryRow(ctx, `SELECT c.oid::text,c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='r'`, table.Schema, table.Name).Scan(&oid, &rls)
	if err != nil || oid != table.ID {
		return nil, errors.New("table changed since discovery; discover tables again")
	}
	if rls {
		return nil, errors.New("row-level security is enabled; full table visibility cannot be certified")
	}
	columns, err := s.tx.Query(ctx, `SELECT attname, atttypid=17 FROM pg_attribute WHERE attrelid=$1::oid AND attnum>0 AND NOT attisdropped ORDER BY attnum`, oid)
	if err != nil {
		return nil, err
	}
	cols := []Column{}
	for columns.Next() {
		var c Column
		if err = columns.Scan(&c.Name, &c.Binary); err != nil {
			columns.Close()
			return nil, err
		}
		cols = append(cols, c)
	}
	err = columns.Err()
	columns.Close()
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 || len(cols) > maxColumns {
		return nil, errors.New("table column count is outside bounded scan limits")
	}
	fields := []string{}
	for _, c := range cols {
		q := pgx.Identifier{c.Name}.Sanitize()
		fields = append(fields, fmt.Sprintf("CASE WHEN octet_length(%s::text)<=%d THEN %s::text ELSE NULL END, coalesce(octet_length(%s::text)>%d,false)", q, maxCell, q, q, maxCell))
	}
	relation := pgx.Identifier{table.Schema, table.Name}.Sanitize()
	if err = runTxCommand(ctx, s.tx, "DECLARE ed_scan_cursor NO SCROLL CURSOR FOR SELECT "+strings.Join(fields, ",")+" FROM ONLY "+relation); err != nil {
		return nil, err
	}
	return &pgReader{tx: s.tx, cols: cols}, nil
}

type pgReader struct {
	tx   pgx.Tx
	cols []Column
}

func (r *pgReader) Columns() []Column        { return r.cols }
func (r *pgReader) SkippedColumns() []string { return nil }

func (r *pgReader) Next(ctx context.Context, max int) ([]Row, error) {
	rows, err := r.tx.Query(ctx, fmt.Sprintf("FETCH FORWARD %d FROM ed_scan_cursor", max), pgx.QueryExecModeExec)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Row{}
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return nil, err
		}
		row := make(Row, len(r.cols))
		for i := range r.cols {
			row[i].Oversized = values[i*2+1] == true
			if v, ok := values[i*2].(string); ok {
				row[i].Value = &v
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (r *pgReader) Close(ctx context.Context) error {
	return runTxCommand(ctx, r.tx, "CLOSE ed_scan_cursor")
}
