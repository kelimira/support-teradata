package teradata

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"log"
	"strings"
	"sync"
	"testing"

	driverpkg "github.com/atl3/go-sql-teradata"
)

// fakeDB scripts result sets per statement, using only the standard library.
// A statement matches the first script whose substring it contains.
type fakeDB struct {
	mu      sync.Mutex
	scripts []script
	log     []string
	args    [][]driver.NamedValue
}
type script struct {
	match string
	cols  []string
	rows  [][]driver.Value
	err   error
	panic bool
}

func (f *fakeDB) on(match string, cols []string, rows ...[]driver.Value) *fakeDB {
	f.scripts = append(f.scripts, script{match: match, cols: cols, rows: rows})
	return f
}
func (f *fakeDB) fail(match string, err error) *fakeDB {
	f.scripts = append(f.scripts, script{match: match, err: err})
	return f
}
func (f *fakeDB) statements() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

type fakeConnector struct{ f *fakeDB }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return &fakeConn{c.f}, nil }
func (c fakeConnector) Driver() driver.Driver                        { return nil }

type fakeConn struct{ f *fakeDB }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (c *fakeConn) find(q string, args []driver.NamedValue) (*script, error) {
	c.f.mu.Lock()
	defer c.f.mu.Unlock()
	c.f.log = append(c.f.log, q)
	c.f.args = append(c.f.args, args)
	for i := range c.f.scripts {
		if s := &c.f.scripts[i]; strings.Contains(q, s.match) {
			if s.panic {
				panic("driver exploded")
			}
			return s, s.err
		}
	}
	return &script{}, nil
}
func (c *fakeConn) ExecContext(_ context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	_, err := c.find(q, a)
	return driver.RowsAffected(0), err
}
func (c *fakeConn) QueryContext(_ context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	s, err := c.find(q, a)
	if err != nil {
		return nil, err
	}
	return &fakeRows{cols: s.cols, rows: s.rows}, nil
}

type fakeRows struct {
	cols []string
	rows [][]driver.Value
	i    int
}

func (r *fakeRows) Columns() []string { return r.cols }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.i >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.i])
	r.i++
	return nil
}

// engine builds an Engine over the fake, with the logon statements answered.
func (f *fakeDB) engine(t *testing.T, cfg Config) *Engine {
	t.Helper()
	e := connectWith(t, f, cfg, nil)
	t.Cleanup(func() { _ = e.Close(context.Background()) })
	return e
}

func tdErr(code uint16) error {
	return &driverpkg.TeradataError{Code: code, Message: "secret dbc:dbc@host"}
}

func newLogger(w *strings.Builder) *log.Logger { return log.New(w, "", 0) }

func connectWith(t *testing.T, f *fakeDB, cfg Config, l *log.Logger) *Engine {
	t.Helper()
	f.scripts = append(f.scripts, script{match: "DBCInfoV", cols: []string{"v"}, rows: [][]driver.Value{{"20"}}}, script{match: "SELECT DATABASE", cols: []string{"d"}, rows: [][]driver.Value{{"d"}}}, script{match: "CURRENT_TIMESTAMP", cols: []string{"t"}, rows: [][]driver.Value{{"2026-11-27 17:29:26"}}})
	old := connect
	connect = func(Config) (*sql.DB, error) { return sql.OpenDB(fakeConnector{f}), nil }
	t.Cleanup(func() { connect = old })
	e, err := Connect(t.Context(), cfg, l)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// stmt returns the last recorded statement containing part.
func (f *fakeDB) stmt(part string) string {
	all := f.statements()
	for i := len(all) - 1; i >= 0; i-- {
		if strings.Contains(all[i], part) {
			return all[i]
		}
	}
	return ""
}

type sqlDB = sql.DB

func openFake(f *fakeDB) *sql.DB { return sql.OpenDB(fakeConnector{f}) }
