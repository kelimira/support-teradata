package serverdb

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Discover never receives another host or credential from the control plane.
// Each connection keeps the deployment's TLS settings and credentials and only
// substitutes a name PostgreSQL advertised. System/template databases are omitted.
func Discover(ctx context.Context, base *pgx.ConnConfig) (Catalog, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	catalog := Catalog{Databases: []Database{}, ObservedAt: time.Now().UTC()}
	conf := base.Copy()
	conf.ConnectTimeout = 3 * time.Second
	conn, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return catalog, errors.New("could not connect for server discovery")
	}
	defer conn.Close(context.Background())
	rows, err := conn.Query(ctx, `SELECT datname, has_database_privilege(current_user,oid,'CONNECT') FROM pg_database WHERE datallowconn AND NOT datistemplate AND datname NOT IN ('postgres','rdsadmin') ORDER BY datname LIMIT 257`)
	if err != nil {
		return catalog, errors.New("database inventory query failed")
	}
	for rows.Next() {
		var d Database
		if err := rows.Scan(&d.Name, &d.Accessible); err != nil {
			rows.Close()
			return catalog, err
		}
		catalog.Databases = append(catalog.Databases, d)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return catalog, err
	}
	if len(catalog.Databases) > 256 {
		return Catalog{}, errors.New("server discovery exceeds 256 databases")
	}
	for i := range catalog.Databases {
		d := &catalog.Databases[i]
		if !d.Accessible {
			d.Reason = "CONNECT permission is required"
			continue
		}
		check, stop := context.WithTimeout(ctx, 3*time.Second)
		c := base.Copy()
		c.Database = d.Name
		c.ConnectTimeout = 3 * time.Second
		db, e := pgx.ConnectConfig(check, c)
		if e != nil {
			d.Accessible = false
			d.Reason = "Connection not available with the agent's credentials"
			stop()
			continue
		}
		var readable, owned, repl, create, logical bool
		e = db.QueryRow(check, `SELECT
    COALESCE(bool_or(has_table_privilege(c.oid,'SELECT') AND has_schema_privilege(n.oid,'USAGE')),false),
    COALESCE(bool_and(pg_has_role(c.relowner,'USAGE')),true)
    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
    WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'`).Scan(&readable, &owned)
		if e == nil {
			e = db.QueryRow(check, `SELECT r.rolsuper OR r.rolreplication OR EXISTS (SELECT 1 FROM pg_roles s WHERE s.rolname='rds_replication' AND pg_has_role(s.oid,'USAGE')), has_database_privilege(current_user,current_database(),'CREATE') FROM pg_roles r WHERE r.rolname=current_user`).Scan(&repl, &create)
		}
		if e == nil {
			e = db.QueryRow(check, "SELECT current_setting('wal_level')='logical'").Scan(&logical)
		}
		_ = db.Close(check)
		stop()
		if e != nil {
			d.Reason = "Could not verify database access"
			continue
		}
		d.CanScan = readable
		d.CanMonitor = repl && create && owned && readable && logical
		switch {
		case !readable:
			d.Reason = "SELECT and schema USAGE are required for accessible tables"
		case !d.CanMonitor:
			d.Reason = "Scans available; monitoring requires logical WAL, replication, database CREATE, and table ownership"
		}
	}
	return catalog, nil
}
