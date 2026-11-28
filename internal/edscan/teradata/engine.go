package teradata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	driver "github.com/atl3/go-sql-teradata"
	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

const maxTables = 5000

// systemDatabases are skipped unless ELASTIO_DBMON_TERADATA_INCLUDE_SYSTEM is set.
// Compared case-insensitively by Teradata. Kept in one place on purpose.
var systemDatabases = []string{"DBC", "SYSLIB", "SYSUDTLIB", "SYSBAR", "SYSSPATIAL", "SYSUIF", "SystemFe", "SysAdmin", "Sys_Calendar", "TD_SYSFNLIB", "TD_SYSXML", "TD_SYSGPL", "TD_SERVER_DB", "TD_SYSAI", "TD_VAL", "TDStats", "TDQCD", "TDMaps", "tdwm", "LockLogShredder", "TDaaS_DB", "dbcmngr", "All", "Default", "Crashdumps", "External_AP", "PUBLIC", "console", "TDPUSER", "SQLJ", "DBCExtension", "TD_ANALYTICS_DB", "val", "TDBCMgmt"}

// connect is replaced by tests with a fake database/sql driver.
var connect = func(c Config) (*sql.DB, error) {
	dc := driver.NewConfig()
	dc.Host, dc.Port, dc.User, dc.Password, dc.Database = c.Host, c.Port, c.User, c.Password, c.Database
	dc.SSLMode = strings.ToUpper(c.SSLMode)
	dc.Timeout = 5 * time.Second
	dc.CopMode, dc.CopLast = false, false // the configured host is used as given
	dc.LOBPrefetch = true                 // the size guard keeps every LOB cell at 8 KiB or less
	cn, err := driver.NewConnector(dc)
	if err != nil {
		return nil, err
	}
	return sql.OpenDB(cn), nil
}

// Engine implements edscan.Engine over one Teradata session.
type Engine struct {
	db      *sql.DB
	cfg     Config
	version string
	dbName  string
}

// Connect logs on, sets the query band so a DBA can see and throttle the scan,
// and reads the version and default database. Errors never contain the DSN.
func Connect(ctx context.Context, cfg Config, logger *log.Logger) (*Engine, error) {
	if cfg.SSLMode == "disable" && logger != nil {
		logger.Printf("Teradata TLS is disabled for %s; the scan session is not encrypted", cfg.Addr())
	}
	db, err := connect(cfg)
	if err != nil {
		return nil, errors.New("could not connect to Teradata")
	}
	db.SetMaxOpenConns(1)
	e := &Engine{db: db, cfg: cfg}
	if err = e.init(ctx); err != nil {
		_ = db.Close() // the logon already failed; its close error adds nothing
		return nil, errors.New("could not connect to Teradata")
	}
	return e, nil
}

func (e *Engine) init(ctx context.Context) (err error) {
	defer protect(&err)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err = e.execute(ctx, queryBand); err != nil {
		return err
	}
	if err = e.one(ctx, &e.version, `SELECT InfoData FROM DBC.DBCInfoV WHERE InfoKey='VERSION'`); err != nil {
		return err
	}
	return e.one(ctx, &e.dbName, `SELECT DATABASE`)
}

// Version and DefaultDatabase feed scan-only registration.
func (e *Engine) Version() string         { return e.version }
func (e *Engine) DefaultDatabase() string { return e.dbName }

// run is the only path to the driver's query methods besides execute.
func (e *Engine) run(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if err := guard(query); err != nil {
		return nil, err
	}
	return e.db.QueryContext(ctx, query, args...)
}

// execute runs a guarded statement that returns no rows.
func (e *Engine) execute(ctx context.Context, query string) error {
	if err := guard(query); err != nil {
		return err
	}
	_, err := e.db.ExecContext(ctx, query)
	return err
}

func (e *Engine) one(ctx context.Context, dest *string, query string, args ...any) error {
	rows, err := e.run(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	if !rows.Next() {
		return errors.Join(rows.Err(), errors.New("no row returned"))
	}
	var v sql.NullString
	if err = rows.Scan(&v); err != nil {
		return err
	}
	*dest = v.String
	return rows.Err()
}

func (e *Engine) Close(context.Context) error { return e.db.Close() }

// Discover reads DBC views only. Tables (T) and NoPI tables (O); no views, queue
// or temporary tables. It never counts rows and never collects statistics.
func (e *Engine) Discover(ctx context.Context) (tables []edscan.Table, err error) {
	defer protect(&err)
	inner, outer := "", ""
	if !e.cfg.IncludeSystem {
		list := "NOT IN (" + systemList() + ")"
		inner, outer = " WHERE DatabaseName "+list, " AND t.DatabaseName "+list
	}
	rows, err := e.run(ctx, fmt.Sprintf(`SELECT TOP %d t.DatabaseName, t.TableName, CAST(t.CreateTimeStamp AS VARCHAR(19)), CAST(t.LastAlterTimeStamp AS VARCHAR(19)), COALESCE(s.CurrentPerm,0)
FROM DBC.TablesV t
LEFT JOIN (SELECT DatabaseName, TableName, SUM(CurrentPerm) AS CurrentPerm FROM DBC.TableSizeV%s GROUP BY 1,2) s
  ON s.DatabaseName=t.DatabaseName AND s.TableName=t.TableName
WHERE t.TableKind IN ('T','O')%s ORDER BY 1,2`, maxTables+1, inner, outer))
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	tables = []edscan.Table{}
	for rows.Next() {
		var t edscan.Table
		var created, altered string
		if err = rows.Scan(&t.Schema, &t.Name, &created, &altered, &t.Bytes); err != nil {
			return nil, mapErr(err)
		}
		if t.ID, err = identity(created, altered); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	if err = rows.Err(); err != nil {
		return nil, mapErr(err)
	}
	if len(tables) > maxTables {
		return nil, errors.New("more than 5000 tables; narrow this database before discovery")
	}
	e.markReadable(ctx, tables)
	return tables, nil
}

func systemList() string {
	quoted := make([]string, len(systemDatabases))
	for i, d := range systemDatabases {
		quoted[i] = "'" + d + "'"
	}
	return strings.Join(quoted, ",")
}

// markReadable sets Readable from the SELECT rights of the logon. If the rights
// cannot be read, every table stays unreadable: fail closed.
func (e *Engine) markReadable(ctx context.Context, tables []edscan.Table) {
	rows, err := e.run(ctx, `SELECT DISTINCT DatabaseName, TableName FROM DBC.UserRightsV WHERE AccessRight='R'`)
	if err != nil {
		return
	}
	defer rows.Close()
	type key struct{ db, tbl string }
	granted := map[key]bool{}
	for rows.Next() {
		var d, t string
		if rows.Scan(&d, &t) != nil {
			return
		}
		granted[key{strings.ToLower(d), strings.ToLower(strings.TrimSpace(t))}] = true
	}
	if rows.Err() != nil {
		return
	}
	for i := range tables {
		d, t := strings.ToLower(tables[i].Schema), strings.ToLower(tables[i].Name)
		tables[i].Readable = granted[key{d, t}] || granted[key{d, "all"}]
	}
}

// identity is the frozen scope of a table: DBC.TablesV exposes no table id, so
// creation and last-alter times stand in. A drop and recreate or an ALTER changes it.
func identity(created, altered string) (string, error) {
	c, err1 := time.Parse("2006-01-02 15:04:05", strings.TrimSpace(created))
	a, err2 := time.Parse("2006-01-02 15:04:05", strings.TrimSpace(altered))
	if err1 != nil || err2 != nil {
		return "", errors.New("unexpected table timestamp from the catalog")
	}
	return fmt.Sprintf("%x.%d", c.Unix(), a.Unix()), nil
}

// protect turns a driver panic into an error so a scan fails and the agent lives.
func protect(err *error) {
	if r := recover(); r != nil {
		*err = errors.New("database driver failure during scan")
	}
}

// mapErr states what happened without echoing driver text that could carry a DSN.
func mapErr(err error) error {
	var te *driver.TeradataError
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.As(err, &te):
		switch te.Code {
		case 7423:
			return errors.New("table is locked; retry later")
		case 3523:
			return errors.New("access denied for this login")
		}
		return fmt.Errorf("database error during scan (Teradata error %d)", te.Code)
	}
	return errors.New("database connection error during scan")
}
