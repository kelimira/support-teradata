package teradata

import (
	"strings"
	"testing"
)

func TestGuardAcceptsOnlyReads(t *testing.T) {
	ok := []string{
		"SELECT 1",
		"select 1 from dbc.tablesv",
		"  SELECT\n 1",
		`LOCKING ROW FOR ACCESS NOWAIT SELECT "a;b" FROM "d"."t"`,
		`locking row for access select 1`,
		`SELECT 'it''s; fine', "col--name" FROM "x"."y"`,
		queryBand,
	}
	for _, q := range ok {
		if err := guard(q); err != nil {
			t.Errorf("refused %q: %v", q, err)
		}
	}
	bad := []string{
		"INSERT INTO t VALUES (1)", "UPDATE t SET a=1", "DELETE FROM t", "DROP TABLE t", "CREATE TABLE t(a int)",
		"CALL p()", "EXEC p", "EXECUTE p", "GRANT SELECT ON t TO u", "ALTER TABLE t ADD c INT", "SET QUERY_BAND = 'x' FOR SESSION",
		"SELECT 1; DROP TABLE t", "SELECT 1;", "SELECT 1 -- ; DROP TABLE t", "SELECT 1 /* x */", "/* x */ DROP TABLE t", "-- x\nDROP TABLE t",
		"insert into t values (1)", "delete from t", "drop table t", "LOCKING ROW FOR ACCESS DELETE FROM t", "LOCKING TABLE t FOR WRITE SELECT 1",
		"SELECTED", "", "   ", "SELECT 'unterminated", "SELECT \x00 1", `SELECT "x`,
	}
	for _, q := range bad {
		if err := guard(q); err == nil {
			t.Errorf("accepted %q", q)
		}
	}
}

func TestQuoteIdent(t *testing.T) {
	good := map[string]string{"t": `"t"`, `a"b`: `"a""b"`, "has space": `"has space"`, "x;y--z": `"x;y--z"`, strings.Repeat("a", 128): `"` + strings.Repeat("a", 128) + `"`}
	for in, want := range good {
		if got, err := quoteIdent(in); err != nil || got != want {
			t.Errorf("quoteIdent(%q)=%q,%v", in, got, err)
		}
	}
	for _, in := range []string{"", "a\x00b", strings.Repeat("a", 129)} {
		if _, err := quoteIdent(in); err == nil {
			t.Errorf("accepted %q", in)
		}
	}
}

// A quoted hostile name must survive the guard as data, and its quote must not close early.
func TestHostileIdentifiersCannotEscapeTheirQuotes(t *testing.T) {
	for _, name := range []string{`a"; DROP TABLE t; --`, `x" UNION SELECT 1 --`, `"`, `""`, "a;b", "a--b", "/* c */"} {
		q, err := quoteIdent(name)
		if err != nil {
			t.Fatal(err)
		}
		if err = guard(`LOCKING ROW FOR ACCESS NOWAIT SELECT 1 FROM ` + q + "." + q); err != nil {
			t.Errorf("%q: %v", name, err)
		}
	}
}

func FuzzGuardNeverAcceptsAWrite(f *testing.F) {
	for _, s := range []string{"SELECT 1", "DROP TABLE t", "SELECT 1; DROP TABLE t", `SELECT "a"`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, q string) {
		if guard(q) != nil {
			return
		}
		u := strings.ToUpper(strings.TrimSpace(q))
		if !strings.HasPrefix(u, "SELECT") && !strings.HasPrefix(u, "LOCKING ROW FOR ACCESS") && q != queryBand {
			t.Fatalf("accepted %q", q)
		}
	})
}
