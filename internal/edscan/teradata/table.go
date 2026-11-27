package teradata

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

const (
	maxCell    = 8 << 10
	maxColumns = 64
)

// Table checks identity and row security, plans the columns, and starts one
// request for the whole table. Its error text is what the user sees.
func (s *session) Table(ctx context.Context, t edscan.Table) (r edscan.TableReader, err error) {
	defer protect(&err)
	if s.open != nil { // one open response per session; a leftover is released first
		s.open.close()
		s.open = nil
	}
	db, tbl := t.Schema, t.Name
	qdb, err := quoteIdent(db)
	if err != nil {
		return nil, err
	}
	qtbl, err := quoteIdent(tbl)
	if err != nil {
		return nil, err
	}
	e := s.e
	var created, altered string
	if err = e.twoStrings(ctx, &created, &altered, `SELECT CAST(CreateTimeStamp AS VARCHAR(19)), CAST(LastAlterTimeStamp AS VARCHAR(19)) FROM DBC.TablesV WHERE DatabaseName=? AND TableName=? AND TableKind IN ('T','O')`, db, tbl); err != nil {
		if errors.Is(err, errNoRow) {
			return nil, errors.New("table changed since discovery; discover tables again")
		}
		return nil, mapErr(err)
	}
	if id, ierr := identity(created, altered); ierr != nil || id != t.ID {
		return nil, errors.New("table changed since discovery; discover tables again")
	}
	var constrained string
	if err = e.one(ctx, &constrained, `SELECT CAST(COUNT(*) AS VARCHAR(10)) FROM DBC.ColumnsV WHERE DatabaseName=? AND TableName=? AND ConstraintId IS NOT NULL`, db, tbl); err != nil || constrained != "0" {
		// A lookup that cannot run is refused as well: full visibility cannot be certified.
		return nil, errors.New("row-level security is enabled; full table visibility cannot be certified")
	}
	cols, skipped, err := e.plan(ctx, db, tbl)
	if err != nil {
		return nil, err
	}
	rd := &reader{cols: cols, skipped: skipped}
	for _, c := range cols {
		rd.columns = append(rd.columns, edscan.Column{Name: c.name, Binary: c.kind == binary})
	}
	if len(cols) == 0 {
		return rd, nil
	}
	fields := make([]string, 0, 2*len(cols))
	for _, c := range cols {
		q, qerr := quoteIdent(c.name)
		if qerr != nil {
			return nil, qerr
		}
		switch c.kind {
		case unguardable: // no length function applies, so never transferred and never clean
			fields = append(fields, "CAST(NULL AS VARCHAR(1))", "CAST(1 AS BYTEINT)")
		case binary:
			fields = append(fields, fmt.Sprintf("CASE WHEN BYTES(%[1]s) <= %[2]d THEN %[1]s END", q, maxCell), fmt.Sprintf("CASE WHEN BYTES(%s) > %d THEN 1 ELSE 0 END", q, maxCell))
		default:
			fields = append(fields, fmt.Sprintf("CASE WHEN CHARACTER_LENGTH(%[1]s) <= %[2]d THEN %[1]s END", q, maxCell), fmt.Sprintf("CASE WHEN CHARACTER_LENGTH(%s) > %d THEN 1 ELSE 0 END", q, maxCell))
		}
	}
	rows, err := e.run(ctx, "LOCKING ROW FOR ACCESS NOWAIT SELECT "+strings.Join(fields, ", ")+" FROM "+qdb+"."+qtbl)
	if err != nil {
		return nil, mapErr(err)
	}
	rd.rows, s.open = rows, rd
	return rd, nil
}

type col struct {
	name string
	kind kind
}

// plan lists the columns to read and the ones skipped.
func (e *Engine) plan(ctx context.Context, db, tbl string) (cols []col, skipped []string, err error) {
	rows, err := e.run(ctx, `SELECT ColumnName, ColumnType FROM DBC.ColumnsV WHERE DatabaseName=? AND TableName=? ORDER BY ColumnId`, db, tbl)
	if err != nil {
		return nil, nil, mapErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, typ sql.NullString
		if err = rows.Scan(&name, &typ); err != nil {
			return nil, nil, mapErr(err)
		}
		n := strings.TrimSpace(name.String)
		if k := classify(typ.String); k == skip {
			skipped = append(skipped, n)
		} else {
			cols = append(cols, col{n, k})
		}
	}
	if err = rows.Err(); err != nil {
		return nil, nil, mapErr(err)
	}
	if len(cols) > maxColumns {
		return nil, nil, errors.New("table column count is outside bounded scan limits")
	}
	return cols, skipped, nil
}

var errNoRow = errors.New("no row returned")

func (e *Engine) twoStrings(ctx context.Context, a, b *string, query string, args ...any) error {
	rows, err := e.run(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return err
		}
		return errNoRow
	}
	var x, y sql.NullString
	if err = rows.Scan(&x, &y); err != nil {
		return err
	}
	*a, *b = x.String, y.String
	return rows.Err()
}

type reader struct {
	cols    []col
	columns []edscan.Column
	skipped []string
	rows    *sql.Rows
	closed  bool
}

func (r *reader) Columns() []edscan.Column { return r.columns }
func (r *reader) SkippedColumns() []string { return r.skipped }

// Next reads up to max rows from the open response. The driver fetches the next
// parcel lazily, so a pause between calls holds no extra rows in memory.
func (r *reader) Next(ctx context.Context, max int) (out []edscan.Row, err error) {
	defer protect(&err)
	if r.rows == nil {
		return nil, nil
	}
	dest := make([]any, 2*len(r.cols))
	holders := make([]any, len(dest))
	for i := range dest {
		dest[i] = &holders[i]
	}
	for len(out) < max && r.rows.Next() {
		if err = r.rows.Scan(dest...); err != nil {
			return nil, mapErr(err)
		}
		row := make(edscan.Row, len(r.cols))
		for i, c := range r.cols {
			row[i].Oversized = truthy(holders[2*i+1])
			if v, ok := cellText(holders[2*i], c.kind == binary); ok {
				row[i].Value = &v
			}
		}
		out = append(out, row)
	}
	if err = r.rows.Err(); err != nil {
		return nil, mapErr(err)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return out, nil
}

func (r *reader) Close(context.Context) error { r.close(); return nil }

// close releases the response; under a cancelled context the driver cancels and drains it.
func (r *reader) close() {
	if r.rows != nil && !r.closed {
		r.closed = true
		_ = r.rows.Close() // best effort: the session is abandoned after a failed close
	}
}

func truthy(v any) bool {
	switch x := v.(type) {
	case int8:
		return x != 0
	case int16:
		return x != 0
	case int32:
		return x != 0
	case int64:
		return x != 0
	case bool:
		return x
	case string:
		return strings.TrimSpace(x) != "" && strings.TrimSpace(x) != "0"
	}
	return false
}

// cellText renders a value as the analyzer expects: text as is, bytes as \x+hex.
func cellText(v any, isBinary bool) (string, bool) {
	switch x := v.(type) {
	case nil:
		return "", false
	case string:
		if isBinary {
			return `\x` + hex.EncodeToString([]byte(x)), true
		}
		return x, true
	case []byte:
		if isBinary {
			return `\x` + hex.EncodeToString(x), true
		}
		return string(x), true
	}
	return "", false
}
