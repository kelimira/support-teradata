package edscan

import (
	"context"
	"time"
)

// Column describes one column a reader returns. Binary cells carry `\x`+hex.
type Column struct {
	Name   string
	Binary bool
}

// Cell is one value. A nil Value is SQL NULL, or a value the engine refused to
// transfer because it exceeded the cell cap (then Oversized is true).
type Cell struct {
	Value     *string
	Oversized bool
}

// Row has exactly one Cell per Column.
type Row []Cell

// Engine is one database product. Scan owns the analysis loop; an engine only
// discovers tables and reads rows.
type Engine interface {
	// Discover reads catalogs only, never COUNT or ANALYZE, and returns at most 5000 tables.
	Discover(ctx context.Context) ([]Table, error)
	Open(ctx context.Context, w Work) (Session, error)
	Close(ctx context.Context) error
}

// Session is one scan's view of the database.
type Session interface {
	Consistency() string                                     // "snapshot" or "per_table"
	SnapshotAt() *time.Time                                  // nil for per_table
	Now(ctx context.Context) (time.Time, error)              // database clock
	Table(ctx context.Context, t Table) (TableReader, error) // identity, row security and column plan; the error text is the user-facing detail
	Finish(ctx context.Context) error
	Abort() // best effort, never panics, safe after Finish
}

// TableReader streams one table.
type TableReader interface {
	Columns() []Column
	SkippedColumns() []string                         // named in the table detail; they do not make the table inconclusive
	Next(ctx context.Context, max int) ([]Row, error) // no rows and a nil error is the end of the table
	Close(ctx context.Context) error
}
