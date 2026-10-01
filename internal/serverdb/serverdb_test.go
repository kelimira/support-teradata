package serverdb

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestResourceNamesCannotEscapeTheirDatabase(t *testing.T) {
	conf, _ := pgx.ParseConfig("postgres://localhost/test")
	id := "11111111-1111-4111-8111-111111111111"
	name := "elastio_dbmon_" + strings.ReplaceAll(id, "-", "")
	valid := Target{ID: id, Database: "test", Slot: name, Publication: name}
	if err := ValidateTarget(valid, conf); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []Target{{ID: "../../escape", Database: "test", Slot: name, Publication: name}, {ID: id, Database: "other", Slot: name, Publication: name}, {ID: id, Database: "test", Slot: "customer_slot", Publication: name}, {ID: id, Database: "test", Slot: name, Publication: "customer_pub"}} {
		if ValidateTarget(bad, conf) == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestLiveServerDiscoveryAndOwnedResourceLifecycle(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	conf, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	admin, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	name := fmt.Sprintf("managed_%d", time.Now().UnixNano())
	if _, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec(context.Background(), "DROP DATABASE "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	}()
	child := conf.Copy()
	child.Database = name
	db, err := pgx.ConnectConfig(ctx, child)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	if _, err = db.Exec(ctx, "CREATE TABLE documents(id int primary key,payload bytea)"); err != nil {
		t.Fatal(err)
	}
	catalog, err := Discover(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, d := range catalog.Databases {
		if d.Name == name {
			found = true
			if !d.CanScan || !d.CanMonitor {
				t.Fatalf("unexpected permissions %+v", d)
			}
		}
	}
	if !found {
		t.Fatal("database not discovered")
	}
	id := "22222222-2222-4222-8222-222222222222"
	resource := "elastio_dbmon_" + strings.ReplaceAll(id, "-", "")
	target := Target{ID: id, Database: name, Slot: resource, Publication: resource, Monitor: true}
	if err = Prepare(ctx, child, target); err != nil {
		t.Fatal(err)
	}
	if err = Prepare(ctx, child, target); err != nil {
		t.Fatal("not idempotent", err)
	}
	if _, err = db.Exec(ctx, "CREATE TABLE future_documents(id int)"); err != nil {
		t.Fatal(err)
	}
	var published bool
	if err = db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_publication_tables WHERE pubname=$1 AND tablename='future_documents')", resource).Scan(&published); err != nil || !published {
		t.Fatalf("future tables not monitored: %v", err)
	}
	if err = Release(ctx, child, target); err != nil {
		t.Fatal(err)
	}
	var resources int
	if err = db.QueryRow(ctx, "SELECT (SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1)+(SELECT count(*) FROM pg_publication WHERE pubname=$1)", resource).Scan(&resources); err != nil || resources != 0 {
		t.Fatalf("resources retained: %d %v", resources, err)
	}
}
