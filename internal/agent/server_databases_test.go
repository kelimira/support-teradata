package agent

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestManagedDatabaseURLChangesOnlyTheDatabase(t *testing.T) {
	for _, original := range []string{"postgres://reader:secret@localhost:5432/original?sslmode=verify-full&application_name=agent", "host=localhost user=reader password=secret port=5432 dbname=original sslmode=verify-full application_name=agent"} {
		for _, name := range []string{"orders", "orders with spaces", "a/b", "quote'and\\slash"} {
			conf, err := pgx.ParseConfig(databaseURL(original, name))
			if err != nil {
				t.Fatal(err)
			}
			if conf.Database != name || conf.Host != "localhost" || conf.User != "reader" || conf.Password != "secret" || conf.Port != 5432 || conf.TLSConfig == nil || conf.TLSConfig.InsecureSkipVerify || conf.RuntimeParams["application_name"] != "agent" {
				t.Fatal("managed connection changed settings or ignored selected database")
			}
		}
	}
}

// A space in a query value must survive a rewrite of the URL: pgx 5.11 reads
// "+" literally, as libpq does, so url.Values.Encode alone would corrupt it.
func TestRewrittenURLKeepsSpacesInOptions(t *testing.T) {
	// "+" is a literal plus to libpq; %2B and %20 are a plus and a space.
	const query = "?options=-c%20statement_timeout%3D5s&password=a+b%2Bc%20d&application_name=x+y"
	check := func(t *testing.T, where string, c *pgconn.Config) {
		t.Helper()
		if got := c.RuntimeParams["options"]; got != "-c statement_timeout=5s" {
			t.Fatalf("%s: options = %q, want %q", where, got, "-c statement_timeout=5s")
		}
		if c.Password != "a+b+c d" {
			t.Fatalf("%s: password = %q, want %q", where, c.Password, "a+b+c d")
		}
		if got := c.RuntimeParams["application_name"]; got != "x+y" {
			t.Fatalf("%s: application_name = %q, want %q", where, got, "x+y")
		}
	}
	conf, err := pgx.ParseConfig(databaseURL("postgres://reader@localhost:5432/original"+query+"&sslmode=disable", "orders"))
	if err != nil {
		t.Fatal(err)
	}
	check(t, "databaseURL", &conf.Config)
	d, err := newDialer("postgres://reader@localhost:5432/db"+query, "slot", "pub")
	if err != nil {
		t.Fatal(err)
	}
	check(t, "dialer plain", d.plain)
	check(t, "dialer stream", d.stream)
}
