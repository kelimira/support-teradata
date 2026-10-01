package agent

import (
	"github.com/jackc/pgx/v5"
	"testing"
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
