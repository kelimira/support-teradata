package agent_test

import (
	"context"
	"errors"
	"io"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/agent"
)

// A major-version upgrade or a restore gives the server a new system
// identifier (elastio/blue-stack#18080). The server, not the agent, decides
// whether the database's record may move; these prove the agent asks only
// when told it may, carries the operator's host-change word, re-creates its
// slot after a rebind, and stops with the reason otherwise.

const previousSystemID = "6999999999999999999"

// restoringDialer is a fakeDialer that can put back a slot.
type restoringDialer struct {
	*fakeDialer
	mu       sync.Mutex
	restores int
	err      error
}

func (d *restoringDialer) RestoreSlot(context.Context) (bool, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.restores++
	return d.err == nil, true, d.err
}

func (d *restoringDialer) restored() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.restores
}

// upgradedServer is a fake server that has database "app" on record under
// previousSystemID, as an agent registered it before the upgrade.
func upgradedServer(changed bool, refuse string) *fakeServer {
	server := newFakeServer()
	server.set(func(s *fakeServer) {
		s.systemOf["app"] = previousSystemID
		s.idOf["app"] = "agent-before-upgrade"
		s.identityChanged, s.refuseRebind = changed, refuse
	})
	return server
}

func rebindConfig(t *testing.T, server *fakeServer, dialer agent.Dialer) agent.Config {
	t.Helper()
	cfg := agent.Config{
		ServerURL: server.URL, APIKey: server.token, DatabaseURL: "postgres://quell@db.example/app",
		Slot: "quell", Publication: "quell", LedgerPath: filepath.Join(t.TempDir(), "ledger"), AgentVersion: "test",
		Intervals: agent.Intervals{Tick: 20 * time.Millisecond, Observe: 50 * time.Millisecond, Keepalive: time.Minute, Heartbeat: 40 * time.Millisecond},
		Log:       log.New(io.Discard, "", 0), Dialer: dialer,
	}
	if testing.Verbose() {
		cfg.Log = log.New(os.Stderr, "agent: ", log.Lmicroseconds)
	}
	return cfg
}

func TestAnUpgradedServerIsReboundAndItsSlotRestored(t *testing.T) {
	server := upgradedServer(true, "")
	defer server.Close()
	dialer := &restoringDialer{fakeDialer: &fakeDialer{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx, rebindConfig(t, server, dialer)) }()

	waitFor(t, "a heartbeat after the rebind", func() int { return len(server.snapshot().heartbeats) }, func(n int) bool { return n > 0 })
	waitFor(t, "a stream", dialer.replicated, func(n int) bool { return n > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}

	regs := server.snapshot().registrations
	if len(regs) != 2 || regs[0].Rebind || !regs[1].Rebind {
		t.Fatalf("registrations = %+v, want a plain one and then one asking to rebind", regs)
	}
	if regs[1].RebindAllowHostChange {
		t.Error("a host change was allowed although the operator did not say so")
	}
	if got := server.snapshot().agents["agent-before-upgrade"].SystemIdentifier; got != systemID {
		t.Errorf("the record holds system identifier %q, want the upgraded server's %q", got, systemID)
	}
	if n := dialer.restored(); n != 1 {
		t.Errorf("slot restored %d times, want once after the rebind", n)
	}
}

func TestTheOperatorsHostChangeWordIsCarriedOnlyOnTheRebind(t *testing.T) {
	server := upgradedServer(true, "")
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cfg := rebindConfig(t, server, &fakeDialer{})
	cfg.RebindAllowHostChange = true
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx, cfg) }()
	waitFor(t, "a heartbeat", func() int { return len(server.snapshot().heartbeats) }, func(n int) bool { return n > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	regs := server.snapshot().registrations
	if len(regs) != 2 || regs[0].RebindAllowHostChange || !regs[1].RebindAllowHostChange {
		t.Fatalf("registrations = %+v", regs)
	}
}

// Another server under the name, and a key that is not the database's: the
// server says CONFLICT, and the agent neither asks to rebind nor touches a
// slot. This is the hijack attempt from the agent's side.
func TestAPlainConflictIsStillFatalAndNeverRebinds(t *testing.T) {
	server := upgradedServer(false, "")
	defer server.Close()
	dialer := &restoringDialer{fakeDialer: &fakeDialer{}}
	err := agent.Run(context.Background(), rebindConfig(t, server, dialer))
	var se *agent.StatusError
	if !errors.As(err, &se) || se.Status != 409 {
		t.Fatalf("Run returned %v, want a 409", err)
	}
	if !strings.Contains(err.Error(), "ELASTIO_DBMON_DATABASE_URL") {
		t.Errorf("the error does not tell the operator what to check: %v", err)
	}
	for _, reg := range server.snapshot().registrations {
		if reg.Rebind {
			t.Fatal("the agent asked to rebind after a plain conflict")
		}
	}
	if dialer.restored() != 0 || dialer.replicated() != 0 {
		t.Error("the agent touched the database after a conflict")
	}
}

func TestARefusedRebindIsFatalWithTheServersReason(t *testing.T) {
	const reason = "the server this database is registered to is still reporting"
	server := upgradedServer(true, reason)
	defer server.Close()
	dialer := &restoringDialer{fakeDialer: &fakeDialer{}}
	err := agent.Run(context.Background(), rebindConfig(t, server, dialer))
	var se *agent.StatusError
	if !errors.As(err, &se) || se.Status != 409 {
		t.Fatalf("Run returned %v, want a 409", err)
	}
	if !strings.Contains(err.Error(), reason) {
		t.Errorf("the error does not carry the server's reason: %v", err)
	}
	if n := len(server.snapshot().registrations); n != 2 {
		t.Errorf("%d registrations, want one plain and one rebind, then stop", n)
	}
	if server.snapshot().agents["agent-before-upgrade"].SystemIdentifier != "" {
		t.Error("the fake recorded a registration it refused")
	}
	if dialer.restored() != 0 {
		t.Error("a slot was created although the rebind was refused")
	}
}

// A slot the restore fails to create is not fatal: the agent runs, and the
// slot observer reports the missing slot as it would any other.
func TestAFailedSlotRestoreDoesNotStopTheAgent(t *testing.T) {
	server := upgradedServer(true, "")
	defer server.Close()
	dialer := &restoringDialer{fakeDialer: &fakeDialer{}, err: errors.New("permission denied to create replication slot")}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx, rebindConfig(t, server, dialer)) }()
	waitFor(t, "a heartbeat", func() int { return len(server.snapshot().heartbeats) }, func(n int) bool { return n > 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
}

// RestoreSlot against a real PostgreSQL: it creates a missing pgoutput
// slot, leaves an existing one alone, and reports a missing publication.
func TestLiveRestoreSlotCreatesOnlyAMissingSlot(t *testing.T) {
	dsn := os.Getenv("QUELL_PG_DSN")
	if dsn == "" {
		t.Skip("QUELL_PG_DSN is not set; this test needs a PostgreSQL with wal_level=logical")
	}
	if u, err := url.Parse(dsn); err == nil && u.Query().Get("sslmode") == "" {
		u.RawQuery = strings.TrimPrefix(u.RawQuery+"&sslmode=disable", "&")
		dsn = u.String()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	admin, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { admin.Close(context.Background()) }) // registered first, so it runs last
	const slot, publication = "quell_rebind_restore_test", "quell_rebind_restore_test"
	exec := func(sql string) {
		t.Helper()
		if _, err := admin.Exec(ctx, sql).ReadAll(); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '" + slot + "'")
	exec("DROP PUBLICATION IF EXISTS " + publication)
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_, _ = admin.Exec(c, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '"+slot+"'").ReadAll()
		_, _ = admin.Exec(c, "DROP PUBLICATION IF EXISTS "+publication).ReadAll()
	})

	d, err := agent.NewDialer(dsn, slot, publication)
	if err != nil {
		t.Fatal(err)
	}
	restorer, ok := d.(agent.SlotRestorer)
	if !ok {
		t.Fatal("the real dialer cannot restore a slot")
	}
	created, pub, err := restorer.RestoreSlot(ctx)
	if err != nil || !created || pub {
		t.Fatalf("first restore: created=%v publication=%v err=%v, want a new slot and no publication", created, pub, err)
	}
	var plugin string
	res := admin.ExecParams(ctx, "SELECT plugin FROM pg_replication_slots WHERE slot_name = $1", [][]byte{[]byte(slot)}, nil, nil, nil).Read()
	if res.Err != nil || len(res.Rows) != 1 {
		t.Fatalf("the slot is not there: %v", res.Err)
	}
	plugin = string(res.Rows[0][0])
	if plugin != "pgoutput" {
		t.Errorf("slot plugin %q, want pgoutput", plugin)
	}

	exec("CREATE PUBLICATION " + publication + " FOR ALL TABLES")
	created, pub, err = restorer.RestoreSlot(ctx)
	if err != nil || created || !pub {
		t.Fatalf("second restore: created=%v publication=%v err=%v, want the slot left alone and the publication found", created, pub, err)
	}
}
