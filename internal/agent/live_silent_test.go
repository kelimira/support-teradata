package agent_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/window"
)

// silencingProxy sits between the agent and PostgreSQL and can make a
// walsender go silent: on the next `silence` replication connections it
// forwards everything up to and including the CopyBothResponse that opens
// the stream, then drops every byte the server sends after it. The agent's
// own messages still reach the server, so its status updates keep the
// walsender's timeout satisfied, exactly as on 2026-10-01 (#21). Ordinary
// connections, and later replication connections, pass untouched.
//
// It parses the protocol's framing, so it needs the plaintext the test
// server speaks (sslmode=disable).
type silencingProxy struct {
	ln       net.Listener
	upstream string
	silence  atomic.Int32
	// streams counts replication connections that reached the stream;
	// silenced, those the proxy silenced; open, streams not yet closed.
	streams, silenced, open atomic.Int32
	wg                      sync.WaitGroup
}

func newSilencingProxy(t *testing.T, upstream string) *silencingProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &silencingProxy{ln: ln, upstream: upstream}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				p.serve(c)
			}()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		p.wg.Wait()
	})
	return p
}

func (p *silencingProxy) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", p.upstream)
	if err != nil {
		return
	}
	defer server.Close()

	// The startup message: length, then parameters as name\0value\0 pairs.
	var n [4]byte
	if _, err := io.ReadFull(client, n[:]); err != nil {
		return
	}
	startup := make([]byte, binary.BigEndian.Uint32(n[:])-4)
	if _, err := io.ReadFull(client, startup); err != nil {
		return
	}
	replication := bytes.Contains(startup, []byte("replication\x00database\x00"))
	if _, err := server.Write(append(n[:], startup...)); err != nil {
		return
	}

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(server, client)
		done <- struct{}{}
	}()
	go func() {
		p.fromServer(client, server, replication)
		done <- struct{}{}
	}()
	<-done
}

// fromServer forwards the server's messages one at a time, and silences the
// stream after the CopyBothResponse ('W') when this connection is one to
// silence. It keeps reading what it drops, so the server never blocks.
func (p *silencingProxy) fromServer(client, server net.Conn, replication bool) {
	silenced := false
	for {
		var head [5]byte
		if _, err := io.ReadFull(server, head[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(head[1:])-4)
		if _, err := io.ReadFull(server, body); err != nil {
			return
		}
		if silenced {
			continue
		}
		if _, err := client.Write(append(head[:], body...)); err != nil {
			return
		}
		if replication && head[0] == 'W' {
			p.streams.Add(1)
			p.open.Add(1)
			defer p.open.Add(-1)
			if p.silence.Add(-1) >= 0 {
				p.silenced.Add(1)
				silenced = true
			}
		}
	}
}

// #21, AGAINST A REAL WALSENDER. The agent's stream opens on an idle
// database and the server never says anything on it again. Before, the
// agent reported streaming for as long as that lasted (2h41m on orders-uat),
// never reconnected, and the slot held every byte the server wrote until
// PostgreSQL invalidated it. Now the heartbeat says degraded, the agent
// closes the stream, opens a fresh one, and the idle slot advances.
//
// wal_sender_timeout is set to 3s for the agent's connections, so the
// stream asks for a reply every second and a Keepalive of 3s is four reply
// intervals, as a minute is against the ten-second default.
func TestLiveASilentStreamIsDegradedAndReconnected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	db := openLiveDatabase(t, ctx)

	u, err := url.Parse(db.dsn)
	if err != nil {
		t.Fatal(err)
	}
	upstream := u.Host
	if u.Port() == "" {
		upstream = net.JoinHostPort(u.Hostname(), "5432")
	}
	proxy := newSilencingProxy(t, upstream)
	proxy.silence.Store(1)
	u.Host = proxy.ln.Addr().String()
	// Append rather than re-encode: libpq reads "+" in a query value literally,
	// which a round trip through url.Values would not keep. The last
	// occurrence of a repeated parameter wins.
	u.RawQuery = strings.TrimPrefix(u.RawQuery+"&options=-c%20wal_sender_timeout%3D3s", "&")
	agentDB := *db
	agentDB.dsn = u.String()

	confirmed := func() uint64 {
		row := db.lsns(t, ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1")
		if len(row) == 0 {
			return 0
		}
		return row[0]
	}
	current := func() uint64 {
		return db.lsns(t, ctx, "SELECT pg_current_wal_lsn()::text WHERE $1::text IS NOT NULL")[0]
	}

	server := newFakeServer()
	defer server.Close()
	iv := agent.Intervals{Tick: 100 * time.Millisecond, Observe: time.Second, Keepalive: 3 * time.Second, Heartbeat: 200 * time.Millisecond}
	started := time.Now()
	runLive(t, ctx, &agentDB, server, t.TempDir()+"/ledger", window.DefaultPolicy(), iv, "silent")
	waitLong(t, time.Minute, "the stream to open and be silenced", proxy.silenced.Load, func(n int32) bool { return n == 1 })

	// The server writes log that holds nothing for the publication, as an
	// idle managed database's housekeeping does. Nothing else is written.
	db.exec(t, ctx, fmt.Sprintf("INSERT INTO %s SELECT g FROM generate_series(1, 2000) g", db.unpublished))
	end := current()

	hb := waitLong(t, time.Minute, "a degraded heartbeat", func() protocol.Heartbeat {
		for _, hb := range server.snapshot().heartbeats {
			if hb.Status == protocol.StatusDegraded {
				return hb
			}
		}
		return protocol.Heartbeat{}
	}, func(hb protocol.Heartbeat) bool { return hb.Status != "" })
	if !strings.Contains(hb.Detail, "since the stream opened") {
		t.Errorf("degraded with %q; want it to say nothing was heard since the stream opened", hb.Detail)
	}
	// While silent, the slot holds: the agent has read no keepalive to
	// confirm, which is the whole of the 2026-10-01 failure.
	if proxy.streams.Load() == 1 {
		if c := confirmed(); c >= end {
			t.Errorf("the slot confirmed %X past %X on a stream that heard nothing", c, end)
		}
	}

	waitLong(t, time.Minute, "a second stream", proxy.streams.Load, func(n int32) bool { return n >= 2 })
	if n := proxy.open.Load(); n != 1 {
		t.Errorf("%d streams open after the reconnect, want the new one alone", n)
	}
	got := waitLong(t, time.Minute, "the idle slot to advance on the new stream", confirmed, func(c uint64) bool { return c >= end })
	t.Logf("silenced, degraded, reconnected and confirmed %X past %X %s after the agent started",
		got, end, time.Since(started).Round(time.Millisecond))
	if n := proxy.streams.Load(); n != 2 {
		t.Errorf("%d streams opened; the one the server talks on should be kept", n)
	}
	if n := len(server.snapshot().windows); n != 0 {
		t.Errorf("%d windows accepted with nothing committed for the publication", n)
	}
}
