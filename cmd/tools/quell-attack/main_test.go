package main

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
)

func TestValidate(t *testing.T) {
	for _, bad := range []struct {
		kind          string
		rows, percent int
	}{{"drop", 10, 100}, {"encrypt", 0, 100}, {"delete", 10, 0}, {"delete", 10, 101}} {
		if validate(bad.kind, bad.rows, bad.percent) == nil {
			t.Errorf("%+v accepted", bad)
		}
	}
	for k := range kinds {
		if err := validate(k, 10, 50); err != nil {
			t.Errorf("%s refused: %v", k, err)
		}
	}
}

// The attack touches the share asked for, never zero rows.
func TestTheAttackTouchesTheShareAskedFor(t *testing.T) {
	for _, c := range []struct{ rows, percent, want int }{{1000, 90, 900}, {1000, 100, 1000}, {3, 10, 1}} {
		a := Attack{Kind: "delete", Rows: c.rows, Percent: c.percent, Table: prefix + "x"}
		if !strings.Contains(a.SQL(), fmt.Sprintf("id <= %d", c.want)) {
			t.Errorf("%d%% of %d: %s", c.percent, c.rows, a.SQL())
		}
	}
}

// Every statement names only the table this run created.
func TestEveryStatementNamesOnlyItsOwnTable(t *testing.T) {
	for k := range kinds {
		a := Attack{Kind: k, Rows: 10, Percent: 100, Table: prefix + k + "_1", Nonce: "1"}
		for _, sql := range append(a.Seed(), a.SQL()) {
			if !strings.Contains(sql, qualified(a.Table)) {
				t.Errorf("%s: %q does not name %s", k, sql, a.Table)
			}
		}
	}
}

// A name goes into SQL as one quoted identifier and never as more statement.
func TestNamesAreQuoted(t *testing.T) {
	for in, want := range map[string]string{
		"quell_attack_delete_1":         `public."quell_attack_delete_1"`,
		`quell_attack_x"; DROP TABLE t`: `public."quell_attack_x""; DROP TABLE t"`,
		"quell_attack_Foo":              `public."quell_attack_Foo"`,
	} {
		if got := qualified(in); got != want {
			t.Errorf("%q quoted as %s, want %s", in, got, want)
		}
	}
}

// Only the exact shape this tool makes is its own: a prefix match is not.
func TestOnlyTheToolsOwnNameShapeIsOwned(t *testing.T) {
	for _, own := range []string{"quell_attack_encrypt_1790716080123456789", "quell_attack_truncate_1"} {
		if !ownName.MatchString(own) {
			t.Errorf("%q not recognised as the tool's own", own)
		}
	}
	for _, foreign := range []string{
		"quell_attack_x; DROP TABLE public.customers; --",
		"quell_attack_Encrypt_1", "quell_attack_encrypt_", "quell_attack_encrypt_12x",
		"quell_attack_drop_1", "quell_attack_encrypt_1\n",
	} {
		if ownName.MatchString(foreign) {
			t.Errorf("%q would be treated as the tool's own", foreign)
		}
	}
}

// Every kind's tables are the tool's own: the pattern is derived from kinds,
// so a kind added there cannot leave its tables to pile up as "foreign".
func TestEveryKindsTablesAreOwned(t *testing.T) {
	for k := range kinds {
		if !ownName.MatchString(prefix + k + "_1") {
			t.Errorf("tables of kind %q are not recognised as the tool's own", k)
		}
	}
}

// Two runs of one kind in the same second get different tables.
func TestTwoRunsInOneSecondDoNotCollide(t *testing.T) {
	base := time.Unix(1_900_000_000, 0)
	a := fmt.Sprint(base.Add(1 * time.Millisecond).UnixNano())
	b := fmt.Sprint(base.Add(2 * time.Millisecond).UnixNano())
	if prefix+"encrypt_"+a == prefix+"encrypt_"+b {
		t.Fatal("same second, same name")
	}
	if !ownName.MatchString(prefix + "encrypt_" + a) {
		t.Errorf("a nanosecond name is not the tool's own shape")
	}
}

func TestBadInvocations(t *testing.T) {
	for name, args := range map[string][]string{
		"no dsn":       {"-dsn", ""},
		"unknown kind": {"-dsn", "postgres://x", "-kind", "drop"},
		"no rows":      {"-dsn", "postgres://x", "-rows", "0"},
	} {
		var out, errs bytes.Buffer
		if code := run(args, &out, &errs, time.Now, sleep); code == 0 {
			t.Errorf("%s: exit 0", name)
		}
	}
}

func liveDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set")
	}
	if u, err := url.Parse(dsn); err == nil && u.Query().Get("sslmode") == "" {
		// Append rather than re-encode: libpq reads "+" in a query value
		// literally, which a round trip through url.Values would not keep.
		u.RawQuery = strings.TrimPrefix(u.RawQuery+"&sslmode=disable", "&")
		dsn = u.String()
	}
	return dsn
}

func count(t *testing.T, conn *pgconn.PgConn, sql string) string {
	t.Helper()
	res := conn.ExecParams(context.Background(), sql, nil, nil, nil, nil).Read()
	if res.Err != nil {
		t.Fatal(res.Err)
	}
	return string(res.Rows[0][0])
}

// EVERY KIND, AGAINST A REAL DATABASE, and only against its own table: a
// table the tool did not create survives -cleanup untouched. And the claim
// the encrypt kind rests on is checked against the real detector: its values
// are ENCRYPTED, and the overwrite kind's are not.
func TestLiveEveryKindDoesWhatItSays(t *testing.T) {
	dsn := liveDSN(t)
	edAddr, edDir := os.Getenv("QUELL_ED_ADDR"), os.Getenv("QUELL_ED_DIR")
	if edAddr == "" || edDir == "" {
		t.Skip("QUELL_ED_ADDR and QUELL_ED_DIR must be set; this test asks the real detector")
	}
	ctx := context.Background()
	conn, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	// Closed by the first cleanup registered, so it runs last: a deferred
	// close would run before every cleanup below and leave their tables.
	t.Cleanup(func() { conn.Close(context.Background()) })
	// Short, so the planted name below fits PostgreSQL's 63-byte identifiers
	// whole: a truncated name would test a different table.
	bystander := fmt.Sprintf("qb_%d", time.Now().UnixNano()%1_000_000)
	exec(ctx, conn, fmt.Sprintf("CREATE TABLE public.%s (id int)", bystander))
	t.Cleanup(func() { exec(context.Background(), conn, "DROP TABLE IF EXISTS public."+bystander) })

	clock := time.Unix(1_900_000_000, 0)
	now := func() time.Time { clock = clock.Add(time.Second); return clock }
	noWait := func(context.Context, time.Duration) error { return nil }
	for _, k := range []string{"encrypt", "overwrite", "delete", "truncate"} {
		var out, errs bytes.Buffer
		if code := run([]string{"-dsn", dsn, "-kind", k, "-rows", "400", "-percent", "90"}, &out, &errs, now, noWait); code != 0 {
			t.Fatalf("%s: exit %d: %s", k, code, errs.String())
		}
	}
	var listed bytes.Buffer
	if run([]string{"-dsn", dsn, "-list"}, &listed, &bytes.Buffer{}, time.Now, noWait) != 0 {
		t.Fatal("list failed")
	}
	byKind := map[string]string{}
	for _, name := range strings.Fields(listed.String()) {
		for k := range kinds {
			if strings.HasPrefix(name, prefix+k+"_") {
				byKind[k] = name
			}
		}
	}
	if len(byKind) != 4 {
		t.Fatalf("listed %v", listed.String())
	}

	if n := count(t, conn, "SELECT count(*) FROM public."+byKind["delete"]); n != "40" {
		t.Errorf("delete of 90%% of 400 left %s rows, want 40", n)
	}
	if n := count(t, conn, "SELECT count(*) FROM public."+byKind["truncate"]); n != "0" {
		t.Errorf("truncate left %s rows", n)
	}

	verdict := func(table string) ed.Classification {
		res := conn.ExecParams(ctx, "SELECT name, contract FROM public."+table+" WHERE id <= 360", nil, nil, nil, nil).Read()
		if res.Err != nil {
			t.Fatal(res.Err)
		}
		values := map[content.Column][]string{}
		for _, r := range res.Rows {
			values[content.Column{Relation: "public." + table, Column: "contract"}] = append(values[content.Column{Relation: "public." + table, Column: "contract"}], string(r[1]))
		}
		c, err := ed.New(edAddr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := content.Analyzer{Detector: c, Dir: edDir, MinBytes: content.DefaultMinBytes, MaxBytes: content.DefaultMaxBytes, Timeout: time.Minute}.
			Analyze(ctx, values, nil, map[string]bool{"public." + table: true})
		if err != nil {
			t.Fatal(err)
		}
		return ed.Classification(v.Answers["public."+table+".contract"])
	}
	if got := verdict(byKind["encrypt"]); got != ed.Encrypted {
		t.Errorf("the encrypt kind's values read as %s to the detector", got)
	}
	if got := verdict(byKind["overwrite"]); got == ed.Encrypted {
		t.Errorf("the overwrite kind's readable values read as %s to the detector", got)
	}

	// THE REVIEW'S ATTACK: a table anyone with CREATE can make, whose name
	// starts with the prefix and carries a DROP of the bystander. Cleanup must
	// neither run it nor drop the planted table, and must say it left it.
	planted := fmt.Sprintf("quell_attack_x; DROP TABLE public.%s; --", bystander)
	if len(planted) > 63 {
		t.Fatalf("the planted name is %d bytes; PostgreSQL would truncate it", len(planted))
	}
	mixed := "quell_attack_Encrypt_1"
	for _, name := range []string{planted, mixed} {
		if err := exec(ctx, conn, "CREATE TABLE "+qualified(name)+" (id int)"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { exec(context.Background(), conn, "DROP TABLE IF EXISTS "+qualified(name)) })
	}

	var cleaned, warned bytes.Buffer
	if run([]string{"-dsn", dsn, "-cleanup"}, &cleaned, &warned, time.Now, noWait) != 0 {
		t.Fatal("cleanup failed")
	}
	for _, name := range []string{planted, mixed} {
		if n := count(t, conn, fmt.Sprintf("SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename = '%s'", strings.ReplaceAll(name, "'", "''"))); n != "1" {
			t.Errorf("cleanup dropped %q, a table it did not create", name)
		}
		if !strings.Contains(warned.String(), name) {
			t.Errorf("cleanup did not say it left %q: %s", name, warned.String())
		}
	}
	if strings.Contains(cleaned.String(), bystander) {
		t.Errorf("cleanup dropped a table it did not create: %s", cleaned.String())
	}
	if n := count(t, conn, fmt.Sprintf("SELECT count(*) FROM pg_tables WHERE tablename = '%s'", bystander)); n != "1" {
		t.Error("the bystander table is gone")
	}
	var left bytes.Buffer
	run([]string{"-dsn", dsn, "-list"}, &left, &bytes.Buffer{}, time.Now, noWait)
	if strings.TrimSpace(left.String()) != "" {
		t.Errorf("the tool's own tables survived cleanup: %s", left.String())
	}
}
