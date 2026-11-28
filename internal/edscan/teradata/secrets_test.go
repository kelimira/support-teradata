package teradata

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

const secretDSN = "teradata://dbc:hunter2@lab.example:1025/?sslmode=require"

func TestRunRefusesWritesBeforeTheDriver(t *testing.T) {
	f := &fakeDB{}
	e := f.engine(t, Config{})
	before := len(f.statements())
	for _, q := range []string{"DELETE FROM t", "DROP TABLE t", "SELECT 1; DROP TABLE t", "CALL p()"} {
		if _, err := e.run(t.Context(), q); err == nil {
			t.Errorf("run accepted %q", q)
		}
		if err := e.execute(t.Context(), q); err == nil {
			t.Errorf("execute accepted %q", q)
		}
	}
	if len(f.statements()) != before {
		t.Fatal("a refused statement reached the driver")
	}
}

// Driver errors carry the DSN in this test; none of it may reach a result.
func TestDriverErrorsDoNotLeakSecrets(t *testing.T) {
	leak := errors.New("dial " + secretDSN + " password=hunter2")
	f := table([]v{"n", "CV"})
	f.fail("LOCKING ROW", leak)
	f.fail("UserRightsV", leak)
	e := f.engine(t, Config{Password: "hunter2"})
	r, err := runScan(t, e, "encryption", "NOT_ENCRYPTED")
	all := []string{err.Error()}
	for _, tr := range r.Tables {
		all = append(all, tr.Detail)
	}
	_, derr := e.Discover(t.Context())
	if derr != nil {
		all = append(all, derr.Error())
	}
	for _, s := range all {
		if strings.Contains(s, "hunter2") || strings.Contains(s, "teradata://") {
			t.Fatalf("leak: %q", s)
		}
	}
}

func TestConnectFailureHasNoSecrets(t *testing.T) {
	old := connect
	defer func() { connect = old }()
	f := &fakeDB{}
	f.fail("QUERY_BAND", errors.New("logon failed for "+secretDSN))
	connect = func(Config) (*sqlDB, error) { return openFake(f), nil }
	_, err := Connect(context.Background(), Config{Password: "hunter2"}, nil)
	if err == nil || strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), "teradata://") {
		t.Fatalf("%v", err)
	}
}

func TestNowIsTheDatabaseClockInUTC(t *testing.T) {
	f := &fakeDB{}
	s, _ := f.engine(t, Config{}).Open(t.Context(), edscan.Work{})
	now, err := s.Now(t.Context())
	if err != nil || now.Year() != 2026 || now.Location().String() != "UTC" {
		t.Fatalf("%v %v", now, err)
	}
	if s.Consistency() != "per_table" || s.SnapshotAt() != nil {
		t.Fatal("a Teradata scan must not claim a snapshot")
	}
}
