package agent_test

import (
	"context"
	"encoding/binary"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// wire is a replication transport that plays pgoutput messages as
// PostgreSQL sends them, then stays open, as a live server does.
type wire struct {
	mu        sync.Mutex
	msgs      [][]byte
	next      int
	confirmed uint64
	lastData  time.Time
	more      chan struct{}
}

func newWire() *wire { return &wire{more: make(chan struct{}, 1)} }

func (w *wire) add(msgs ...[]byte) {
	w.mu.Lock()
	w.msgs = append(w.msgs, msgs...)
	w.mu.Unlock()
	select {
	case w.more <- struct{}{}:
	default:
	}
}

func (w *wire) Next(ctx context.Context) ([]byte, error) {
	for {
		w.mu.Lock()
		if w.next < len(w.msgs) {
			m := w.msgs[w.next]
			w.msgs[w.next] = nil
			w.next++
			w.lastData = time.Now()
			w.mu.Unlock()
			return m, nil
		}
		w.mu.Unlock()
		select {
		case <-w.more:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (w *wire) Confirm(_ context.Context, lsn uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if lsn > w.confirmed {
		w.confirmed = lsn
	}
	return nil
}

func (w *wire) Close() error { return nil }

func (w *wire) confirmedLSN() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.confirmed
}

// pgSource is a real pgoutput source over the wire, with the liveness the
// agent asks of a replication connection.
type pgSource struct {
	*pgoutput.Source
	w *wire
}

func (s *pgSource) CaughtUp() time.Time { return time.Time{} }

func (s *pgSource) Liveness() (time.Time, time.Time) {
	s.w.mu.Lock()
	defer s.w.mu.Unlock()
	return time.Now(), s.w.lastData
}

// wireDialer hands out one pgoutput source over one wire, for ever.
type wireDialer struct {
	fakeDialer
	w *wire
}

func (d *wireDialer) Replicate(_ context.Context, sourceID, lineage string, _ uint64, _ func() bool) (agent.Replication, error) {
	return &pgSource{Source: pgoutput.NewSource(sourceID, lineage, d.w), w: d.w}, nil
}

// pgoutput wire messages.

func be16(v uint16) []byte { return binary.BigEndian.AppendUint16(nil, v) }
func be32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }
func be64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

var pgEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func pgTime(t time.Time) []byte { return be64(uint64(t.Sub(pgEpoch).Microseconds())) }

func relationMsg(oid uint32, table string) []byte {
	m := append([]byte{'R'}, be32(oid)...)
	m = append(append(m, "public"...), 0)
	m = append(append(m, table...), 0)
	m = append(m, 'd')
	m = append(m, be16(2)...)
	for i, col := range []string{"id", "body"} {
		m = append(m, byte(1-min(i, 1)))
		m = append(append(m, col...), 0)
		m = append(m, be32(25)...)
		m = append(m, be32(0xffffffff)...)
	}
	return m
}

func beginMsg(lsn uint64, at time.Time, xid uint32) []byte {
	m := append([]byte{'B'}, be64(lsn)...)
	m = append(m, pgTime(at)...)
	return append(m, be32(xid)...)
}

func commitMsg(lsn uint64, at time.Time) []byte {
	m := append([]byte{'C', 0}, be64(lsn)...)
	m = append(m, be64(lsn+0x28)...)
	return append(m, pgTime(at)...)
}

func text(m []byte, s string) []byte {
	m = append(m, 't')
	m = append(m, be32(uint32(len(s)))...)
	return append(m, s...)
}

func deleteMsg(oid uint32, id int) []byte {
	m := append([]byte{'D'}, be32(oid)...)
	m = append(m, 'K')
	m = append(m, be16(2)...)
	return append(text(m, strconv.Itoa(id)), 'n')
}

func insertMsg(oid uint32, id int) []byte {
	m := append([]byte{'I'}, be32(oid)...)
	m = append(m, 'N')
	m = append(m, be16(2)...)
	return text(text(m, strconv.Itoa(id)), "row "+strconv.Itoa(id))
}

// A transaction far past the agent's budget, end to end: it does not stop
// the agent, the window is judged from its counts and the deletion still
// fires, the observation says what happened, the slot advances past it once
// the server accepts the window, the ledger stores counts rather than the
// transaction, and the stream carries on with the next one.
func TestAnOversizedTransactionIsJudgedFromCountsAndTheSlotMovesOn(t *testing.T) {
	const rows, deleted = 20_000, 19_000 // 95% of orders
	server := newFakeServer()
	server.set(func(s *fakeServer) { s.holdWindow = true })
	w := newWire()
	dialer := &wireDialer{fakeDialer: fakeDialer{sizes: map[string]int{"public.orders": rows, "public.audit": 10}}, w: w}
	var ledgerPath string
	r := start(t, server, &dialer.fakeDialer, func(c *agent.Config) {
		c.Dialer = dialer
		c.TransactionBudget = 64 << 10
		c.Resources = agent.Resources{MemoryLimitBytes: 512 << 20}
		ledgerPath = c.LedgerPath
	})

	big := time.Date(2026, 9, 24, 12, 0, 0, 0, time.UTC)
	const bigLSN = 0x3000000
	msgs := [][]byte{relationMsg(16400, "orders"), relationMsg(16401, "audit"), beginMsg(bigLSN, big, 700)}
	for i := 1; i <= deleted; i++ {
		msgs = append(msgs, deleteMsg(16400, i))
	}
	w.add(append(msgs, commitMsg(bigLSN, big))...)

	// Durable, offered, refused: nothing is acknowledged yet (invariant 4),
	// and what the ledger holds is the counts, not the transaction, so the
	// next start has nothing large to read back.
	waitFor(t, "the ledger to hold the oversized transaction", r.server.lastPosition,
		func(p evidence.Position) bool { return p.Ordinal == bigLSN })
	waitFor(t, "the window to be offered and refused", func() int { return r.server.snapshot().windowTries }, func(n int) bool { return n >= 2 })
	if got := w.confirmedLSN(); got >= bigLSN {
		t.Fatalf("acknowledged %X before the server accepted a window for it", got)
	}
	if info, err := os.Stat(ledgerPath); err != nil || info.Size() > 4096 {
		t.Fatalf("the ledger holds %v bytes for a %d-row transaction (%v)", info.Size(), deleted, err)
	}
	server.set(func(s *fakeServer) { s.holdWindow = false })

	windows := waitFor(t, "the oversized window to be accepted", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(ws []protocol.JudgedWindow) bool { return len(ws) >= 1 })
	win := windows[0]
	if win.To.Ordinal != bigLSN || win.Transactions != 1 {
		t.Fatalf("window is %+v", win)
	}
	if len(win.Relations) != 1 || win.Relations[0].Deleted != deleted {
		t.Errorf("the window's relation counts are %+v, want %d deleted from orders", win.Relations, deleted)
	}

	var del, over *rules.Finding
	for i, f := range win.Findings {
		switch f.Detector {
		case rules.DetectorBulkDeletion:
			del = &win.Findings[i]
		case rules.DetectorOversizedTransaction:
			over = &win.Findings[i]
		}
	}
	if del == nil || del.Verdict != rules.VerdictFinding || del.Severity != rules.SeverityHigh || del.RowsDeleted != deleted {
		t.Fatalf("the 95%% deletion judged from counts is %+v", del)
	}
	if over == nil || over.Verdict != rules.VerdictUndecidable || over.Severity != rules.SeverityNone || over.Oversized == nil {
		t.Fatalf("no oversized observation: %+v", over)
	}
	o := over.Oversized
	if len(o.Transactions) != 1 || o.Transactions[0].Changes != deleted || o.Transactions[0].CommitPosition != "0/3000000" ||
		o.BudgetBytes != 64<<10 || o.MemoryLimitBytes != 512<<20 || o.RecommendedTaskMemoryMiB != 512 {
		t.Errorf("the observation is %+v, transactions %+v", o, o.Transactions)
	}

	// The slot moves past the oversized transaction once the window is
	// accepted, to the commit's end position, as for any window.
	waitFor(t, "the slot to advance past the oversized transaction", w.confirmedLSN, func(n uint64) bool { return n >= bigLSN })

	// And the stream carries on, holding the next transaction whole.
	small := big.Add(10 * time.Minute)
	const smallLSN = 0x4000000
	w.add(beginMsg(smallLSN, small, 701), insertMsg(16401, 1), commitMsg(smallLSN, small))
	windows = waitFor(t, "the next window", func() []protocol.JudgedWindow { return r.server.snapshot().windows },
		func(ws []protocol.JudgedWindow) bool { return len(ws) >= 2 })
	for _, f := range windows[1].Findings {
		if f.Detector == rules.DetectorOversizedTransaction {
			t.Errorf("an ordinary window after an oversized one carried %+v", f)
		}
	}
	waitFor(t, "the slot to advance past the next one", w.confirmedLSN, func(n uint64) bool { return n >= smallLSN })

	select {
	case err := <-r.done:
		t.Fatalf("the agent stopped: %v", err)
	default:
	}
}

// The heartbeat reports what the agent runs in.
func TestTheHeartbeatReportsTheAgentsResources(t *testing.T) {
	server := newFakeServer()
	r := start(t, server, &fakeDialer{}, func(c *agent.Config) {
		c.Resources = agent.Resources{MemoryLimitBytes: 1 << 30, CPUMillis: 500,
			PeakRSS: func() (int64, bool) { return 77 << 20, true }}
	})
	hb := waitFor(t, "a heartbeat", func() []protocol.Heartbeat { return r.server.snapshot().heartbeats },
		func(h []protocol.Heartbeat) bool { return len(h) >= 1 })[0]
	if hb.MemoryLimitBytes == nil || *hb.MemoryLimitBytes != 1<<30 ||
		hb.MemoryPeakBytes == nil || *hb.MemoryPeakBytes != 77<<20 ||
		hb.TaskCPUMillis == nil || *hb.TaskCPUMillis != 500 {
		t.Errorf("heartbeat resources: limit %v peak %v cpu %v", hb.MemoryLimitBytes, hb.MemoryPeakBytes, hb.TaskCPUMillis)
	}
}

// With nothing known the fields are absent, not zero.
func TestTheHeartbeatOmitsWhatItCannotRead(t *testing.T) {
	server := newFakeServer()
	r := start(t, server, &fakeDialer{}, nil)
	hb := waitFor(t, "a heartbeat", func() []protocol.Heartbeat { return r.server.snapshot().heartbeats },
		func(h []protocol.Heartbeat) bool { return len(h) >= 1 })[0]
	if hb.MemoryLimitBytes != nil || hb.MemoryPeakBytes != nil || hb.TaskCPUMillis != nil {
		t.Errorf("heartbeat invented resources: %v %v %v", hb.MemoryLimitBytes, hb.MemoryPeakBytes, hb.TaskCPUMillis)
	}
}

// The budget follows the Go memory limit, else the task's, else the smallest
// task's: never unbounded.
func TestTheBudgetFollowsTheMemoryLimit(t *testing.T) {
	for _, c := range []struct {
		res  agent.Resources
		want int64
	}{
		{agent.Resources{GoMemoryLimitBytes: 1000 << 20, MemoryLimitBytes: 4 << 30}, (1000 << 20) / 100 * 30},
		{agent.Resources{MemoryLimitBytes: 1 << 30}, (1 << 30) / 100 * 80 / 100 * 30},
		{agent.Resources{}, (512 << 20) / 100 * 80 / 100 * 30},
	} {
		if got := c.res.Budget(); got != c.want {
			t.Errorf("%+v: budget %d, want %d", c.res, got, c.want)
		}
	}
}
