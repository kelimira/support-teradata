package serverdb

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Prepare creates only names derived from the child source ID. It never
// alters the customer's existing publication or slot. Selecting monitoring in
// the UI authorizes these database-local resources.
func Prepare(ctx context.Context, conf *pgx.ConnConfig, target Target) error {
	if err := ValidateTarget(target, conf); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	db, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return errors.New("could not connect to prepare monitoring")
	}
	defer db.Close(context.Background())
	if _, err = db.Exec(ctx, "SET lock_timeout='250ms'; SET statement_timeout='5s'"); err != nil {
		return err
	}
	var exists, allTables bool
	if err = db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_publication WHERE pubname=$1), COALESCE((SELECT puballtables FROM pg_publication WHERE pubname=$1),false)", target.Publication).Scan(&exists, &allTables); err != nil {
		return err
	}
	var superuser bool
	if err = db.QueryRow(ctx, "SELECT rolsuper FROM pg_roles WHERE rolname=current_user").Scan(&superuser); err != nil {
		return err
	}
	if !exists && superuser {
		if _, err = db.Exec(ctx, "CREATE PUBLICATION "+pgx.Identifier{target.Publication}.Sanitize()+" FOR ALL TABLES"); err != nil {
			return err
		}
		exists = true
		allTables = true
	}
	if !allTables {
		rows, e := db.Query(ctx, `SELECT n.nspname,c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname,c.relname LIMIT 5001`)
		if e != nil {
			return e
		}
		var tables []string
		for rows.Next() {
			var schema, name string
			if e = rows.Scan(&schema, &name); e != nil {
				rows.Close()
				return e
			}
			tables = append(tables, pgx.Identifier{schema, name}.Sanitize())
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		if len(tables) == 0 || len(tables) > 5000 {
			return errors.New("monitoring requires between 1 and 5000 tables")
		}
		sql := "CREATE PUBLICATION " + pgx.Identifier{target.Publication}.Sanitize() + " FOR TABLE "
		if exists {
			sql = "ALTER PUBLICATION " + pgx.Identifier{target.Publication}.Sanitize() + " SET TABLE "
		}
		for i, t := range tables {
			if i > 0 {
				sql += ","
			}
			sql += t
		}
		if _, err = db.Exec(ctx, sql); err != nil {
			return errors.New("could not create publication with the agent's permissions")
		}
	}
	var plugin, database string
	err = db.QueryRow(ctx, "SELECT plugin,database FROM pg_replication_slots WHERE slot_name=$1", target.Slot).Scan(&plugin, &database)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = db.Exec(ctx, "SELECT pg_create_logical_replication_slot($1,'pgoutput')", target.Slot)
		return err
	}
	if err != nil {
		return err
	}
	if plugin != "pgoutput" || database != conf.Database {
		return errors.New("managed slot belongs to another database or plugin")
	}
	return nil
}

// Release removes only this feature's named resources after its worker stopped.
func Release(ctx context.Context, conf *pgx.ConnConfig, target Target) error {
	if err := ValidateTarget(target, conf); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return err
	}
	defer db.Close(context.Background())
	if _, err = db.Exec(ctx, "SET lock_timeout='250ms'; SET statement_timeout='5s'"); err != nil {
		return err
	}
	var active bool
	if err = db.QueryRow(ctx, "SELECT COALESCE(bool_or(active),false) FROM pg_replication_slots WHERE slot_name=$1", target.Slot).Scan(&active); err != nil {
		return err
	}
	if active {
		return errors.New("managed slot is still active; publication retained")
	}
	if _, err = db.Exec(ctx, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND database=current_database() AND NOT active", target.Slot); err != nil {
		return err
	}
	_, err = db.Exec(ctx, "DROP PUBLICATION IF EXISTS "+pgx.Identifier{target.Publication}.Sanitize())
	return err
}

func ValidateTarget(t Target, conf *pgx.ConnConfig) error {
	raw := strings.ReplaceAll(t.ID, "-", "")
	_, err := hex.DecodeString(raw)
	if err != nil || len(t.ID) != 36 || len(raw) != 32 || t.ID[8] != '-' || t.ID[13] != '-' || t.ID[18] != '-' || t.ID[23] != '-' || strings.ToLower(t.ID) != t.ID || t.Database != conf.Database {
		return errors.New("invalid managed database identity")
	}
	name := "elastio_dbmon_" + strings.ReplaceAll(t.ID, "-", "")
	if t.Slot != name || t.Publication != name {
		return errors.New("managed resources must use the child database identity")
	}
	return nil
}
