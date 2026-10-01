// Command quell-attack stages an attack on a PostgreSQL database that an agent
// is watching, so the finding it should produce can be watched arriving in the
// UI.
//
//	quell-attack -dsn "$DSN" -kind encrypt -rows 5000
//	quell-attack -dsn "$DSN" -kind delete  -rows 20000 -percent 90
//	quell-attack -dsn "$DSN" -list
//	quell-attack -dsn "$DSN" -cleanup
//
// IT ONLY TOUCHES TABLES IT CREATED. Every run makes its own table,
// quell_attack_<kind>_<unix time>, seeds it, and attacks that. Nothing
// already in the database is read, changed or dropped; -cleanup drops only
// quell_attack_* tables. The publication must include new tables (FOR ALL
// TABLES) for the agent to see them.
//
// Timing is the agent's, not this tool's. The agent measures a deletion
// against a table size sampled BEFORE it, once a minute, so the seeded table is
// analysed and left to settle (-settle) before the attack. The finding is
// judged once the database has been quiet for a minute and then posted, so it
// reaches the UI a minute or two after the attack commits.
//
// Kinds, and what each should produce:
//
//	encrypt    every data column overwritten in place with ciphertext-shaped
//	           bytes: a HIGH bulk_overwrite finding with a content-analysis
//	           check naming the encrypted columns -- when the agent runs with
//	           content analysis on. Without it, the rewrite is undecidable.
//	overwrite  the same rows rewritten with readable text: the migration that
//	           looks like the attack. Undecidable, and so not listed by
//	           default: the negative control for encrypt.
//	delete     -percent of the rows deleted in one transaction: a HIGH
//	           bulk_deletion finding when that is at least 60% of the table.
//	truncate   the table truncated: a bulk_deletion finding from the table's
//	           size, since TRUNCATE carries no row count.
//
// This is a lab instrument (cmd/tools/README.md): nothing in the product
// imports it.
package main

import (
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/scanfixture"
	"github.com/jackc/pgx/v5/pgconn"
)

// prefix names every table this tool creates, and the only ones it drops.
const prefix = "quell_attack_"

// ownName is the exact shape of a name this tool makes: the prefix, a kind,
// and a nanosecond time. -list and -cleanup act on nothing else. A prefix
// match is not enough: anyone who can CREATE in public can make a table whose
// name starts with the prefix and carries SQL, and -cleanup runs as the DSN's
// role, which is usually the more privileged one.
// Built from kinds, so a kind added there is recognised here too.
var ownName = regexp.MustCompile(`^` + prefix + `(` + strings.Join(kindNames(), "|") + `)_[0-9]+$`)

// kindNames is every kind, sorted, so the pattern is the same on every run.
func kindNames() []string {
	names := make([]string, 0, len(kinds))
	for k := range kinds {
		names = append(names, k)
	}
	sort.Strings(names)
	return names
}

// ident quotes a name for SQL, so what is interpolated is always one
// identifier and never more statement. Every table name is quoted, including
// the ones this tool built itself.
func ident(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// qualified is public.<name>, quoted.
func qualified(name string) string { return "public." + ident(name) }

// Attack is one run.
type Attack struct {
	Kind    string
	Rows    int
	Percent int
	Table   string
	Nonce   string
}

var kinds = map[string]string{
	"corrupt":   "corrupted gzip values detected by an on-demand corruption scan; preserves the clean seeded values as a negative control",
	"encrypt":   "a HIGH bulk_overwrite finding with a content-analysis check naming the encrypted columns (needs the agent's content analysis on; without it, undecidable and not listed by default)",
	"overwrite": "no finding in the default list: a readable rewrite with no declared limit is undecidable -- the migration that looks like the attack",
	"delete":    "a HIGH bulk_deletion finding when -percent is at least 60 (the share of the table destroyed)",
	"truncate":  "a bulk_deletion finding from the table's size (TRUNCATE carries no row count)",
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, time.Now, sleep))
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func run(args []string, stdout, stderr io.Writer, now func() time.Time, wait func(context.Context, time.Duration) error) int {
	fs := flag.NewFlagSet("quell-attack", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dsn := fs.String("dsn", os.Getenv("QUELL_ATTACK_DSN"), "PostgreSQL URL of the watched database (default from QUELL_ATTACK_DSN); needs CREATE on the public schema")
	kind := fs.String("kind", "encrypt", "encrypt, overwrite, delete or truncate")
	rows := fs.Int("rows", 5000, "rows to seed the attacked table with")
	percent := fs.Int("percent", 100, "share of the rows attacked, 1 to 100 (encrypt, overwrite, delete)")
	settle := fs.Duration("settle", 75*time.Second, "wait between seeding and attacking, so the agent's once-a-minute size sample sees the table")
	list := fs.Bool("list", false, "list the tables this tool has created, and stop")
	cleanup := fs.Bool("cleanup", false, "drop every table this tool created, and stop")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: quell-attack [flags]")
		fs.PrintDefaults()
		fmt.Fprintln(stderr, "\nkinds:")
		for _, k := range kindNames() {
			fmt.Fprintf(stderr, "  %-10s %s\n", k, kinds[k])
		}
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "quell-attack: "+format+"\n", a...)
		return 1
	}
	if *dsn == "" {
		return fail("-dsn (or QUELL_ATTACK_DSN) is required")
	}
	if !*list && !*cleanup {
		if err := validate(*kind, *rows, *percent); err != nil {
			fs.Usage()
			return fail("%v", err)
		}
	}

	ctx := context.Background()
	conn, err := pgconn.Connect(ctx, *dsn)
	if err != nil {
		return fail("connect: %v", err)
	}
	defer conn.Close(context.Background())

	switch {
	case *list:
		tables, foreign, err := ours(ctx, conn)
		if err != nil {
			return fail("%v", err)
		}
		for _, t := range tables {
			fmt.Fprintln(stdout, t)
		}
		warnForeign(stderr, foreign)
		return 0
	case *cleanup:
		tables, foreign, err := ours(ctx, conn)
		if err != nil {
			return fail("%v", err)
		}
		for _, t := range tables {
			if err := exec(ctx, conn, "DROP TABLE IF EXISTS "+qualified(t)); err != nil {
				return fail("drop %s: %v", t, err)
			}
			fmt.Fprintf(stdout, "dropped %s\n", t)
		}
		warnForeign(stderr, foreign)
		return 0
	}

	a := Attack{Kind: *kind, Rows: *rows, Percent: *percent}
	// Nanoseconds, so two runs of one kind in the same second -- a script --
	// never collide at CREATE TABLE.
	a.Nonce = fmt.Sprint(now().UnixNano())
	a.Table = prefix + a.Kind + "_" + a.Nonce

	say := func(format string, args ...any) {
		fmt.Fprintf(stdout, "%s  "+format+"\n", append([]any{now().UTC().Format("15:04:05")}, args...)...)
	}
	say("creating public.%s and seeding %d rows", a.Table, a.Rows)
	for _, sql := range a.Seed() {
		if err := exec(ctx, conn, sql); err != nil {
			return fail("seed: %v", err)
		}
	}
	say("waiting %s for the agent to sample the table's size before the attack", *settle)
	if err := wait(ctx, *settle); err != nil {
		return fail("%v", err)
	}
	say("attack: %s", a.Describe())
	if err := exec(ctx, conn, a.SQL()); err != nil {
		return fail("attack: %v", err)
	}
	say("committed. Expect %s", kinds[a.Kind])
	if a.Kind == "corrupt" {
		say("Select public.%s in Database Scans and run a corruption scan; expected result: Corrupted", a.Table)
		return 0
	}
	say("it is judged once the database has been quiet for a minute, then posted: look for public.%s in a minute or two", a.Table)
	return 0
}

func validate(kind string, rows, percent int) error {
	if _, ok := kinds[kind]; !ok {
		return fmt.Errorf("unknown -kind %q", kind)
	}
	if rows < 1 || rows > 5_000_000 {
		return errors.New("-rows must be between 1 and 5,000,000")
	}
	if percent < 1 || percent > 100 {
		return errors.New("-percent must be between 1 and 100")
	}
	return nil
}

// Seed creates the table and fills it with ordinary-looking rows, then
// analyses it so PostgreSQL's size estimate -- what the agent samples -- is
// the real one.
func (a Attack) Seed() []string {
	if a.Kind == "corrupt" {
		return []string{
			fmt.Sprintf("CREATE TABLE %s (id bigint PRIMARY KEY, payload bytea NOT NULL)", qualified(a.Table)),
			fmt.Sprintf("INSERT INTO %s SELECT g,decode('%s','hex') FROM generate_series(1,%d) g", qualified(a.Table), hex.EncodeToString(scanfixture.Gzip()), a.Rows),
			"ANALYZE " + qualified(a.Table),
		}
	}
	return []string{
		fmt.Sprintf("CREATE TABLE %s (id bigint PRIMARY KEY, name text NOT NULL, contract text NOT NULL)", qualified(a.Table)),
		fmt.Sprintf(`INSERT INTO %s
SELECT g,
       (ARRAY['Acme','Globex','Initech','Umbrella','Hooli'])[1 + g %% 5] || ' Industries Ltd, account ' || g,
       'Net 30. Renews ' || (2026 + g %% 3) || '. Account manager on file; invoices by post to the registered office.'
FROM generate_series(1, %d) g`, qualified(a.Table), a.Rows),
		"ANALYZE " + qualified(a.Table),
	}
}

// attacked is how many rows the attack touches: the first ones by key.
func (a Attack) attacked() int {
	n := a.Rows * a.Percent / 100
	if n < 1 {
		n = 1
	}
	return n
}

// SQL is the attack, one transaction.
func (a Attack) SQL() string {
	switch a.Kind {
	case "corrupt":
		return fmt.Sprintf("UPDATE %s SET payload=decode('%s','hex') WHERE id <= %d", qualified(a.Table), hex.EncodeToString(scanfixture.CorruptedGzip()), a.attacked())
	case "encrypt":
		// Ciphertext-shaped: SHA-256 output keyed by row and run, base64 the
		// way a text column carries binary. No extension is needed, so it
		// runs on any PostgreSQL the agent supports.
		h := func(tag string) string {
			return fmt.Sprintf("sha256(convert_to('%s' || id || '-%s', 'UTF8'))", tag, a.Nonce)
		}
		return fmt.Sprintf(`UPDATE %s
SET name     = encode(%s || %s, 'base64'),
    contract = encode(%s || %s || %s, 'base64')
WHERE id <= %d`, qualified(a.Table), h("n1"), h("n2"), h("c1"), h("c2"), h("c3"), a.attacked())
	case "overwrite":
		return fmt.Sprintf(`UPDATE %s
SET name     = 'Customer ' || id || ' (migrated)',
    contract = 'Standard terms v2, migrated ' || current_date || '. See the new contract register.'
WHERE id <= %d`, qualified(a.Table), a.attacked())
	case "delete":
		return fmt.Sprintf("DELETE FROM %s WHERE id <= %d", qualified(a.Table), a.attacked())
	case "truncate":
		return "TRUNCATE " + qualified(a.Table)
	}
	panic("unvalidated kind " + a.Kind)
}

// Describe says what the attack does, in a line.
func (a Attack) Describe() string {
	switch a.Kind {
	case "encrypt":
		return fmt.Sprintf("encrypting name and contract in place in %d of %d rows", a.attacked(), a.Rows)
	case "overwrite":
		return fmt.Sprintf("rewriting name and contract with readable text in %d of %d rows", a.attacked(), a.Rows)
	case "delete":
		return fmt.Sprintf("deleting %d of %d rows", a.attacked(), a.Rows)
	case "truncate":
		return fmt.Sprintf("truncating all %d rows", a.Rows)
	}
	return a.Kind
}

// ours lists the tables this tool created, by their exact name shape, and
// separately any other table that merely starts with the prefix: those are
// reported and never touched.
func ours(ctx context.Context, conn *pgconn.PgConn) (own, foreign []string, err error) {
	res := conn.ExecParams(ctx,
		"SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND starts_with(tablename, $1) ORDER BY tablename",
		[][]byte{[]byte(prefix)}, nil, nil, nil).Read()
	if res.Err != nil {
		return nil, nil, res.Err
	}
	for _, r := range res.Rows {
		name := string(r[0])
		if ownName.MatchString(name) {
			own = append(own, name)
		} else {
			foreign = append(foreign, name)
		}
	}
	return own, foreign, nil
}

func warnForeign(w io.Writer, foreign []string) {
	for _, name := range foreign {
		fmt.Fprintf(w, "quell-attack: not touching %q: it starts with %s but is not a name this tool makes\n", name, prefix)
	}
}

func exec(ctx context.Context, conn *pgconn.PgConn, sql string) error {
	_, err := conn.Exec(ctx, sql).ReadAll()
	return err
}
