package agent

import (
	"context"
	"crypto/x509"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/replication"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// rdsBundle is Amazon's global RDS certificate bundle, added to the system
// roots so an RDS endpoint verifies under sslmode=verify-full without the
// customer having to install anything. Copied from the shared-services port.
//
//go:embed certs/global-bundle.pem
var rdsBundle []byte

// Identity is what the database says about itself at registration.
type Identity struct {
	SystemIdentifier string
	Lineage          string
	ServerVersion    string
	Host             string
	Port             int
	Database         string
	User             string
}

// Replication is an open stream and how recently it was heard from.
type Replication interface {
	source.Source
	source.Checkpointer
	// Liveness reports when anything last arrived (keepalives included) and
	// when a transaction last did.
	Liveness() (lastHeard, lastData time.Time)
	// CaughtUp is when the stream was first known to have read everything
	// written before it opened; zero until then. See replication.Conn.CaughtUp.
	CaughtUp() time.Time
	// Confirmed is the last commit position acknowledged to the server.
	Confirmed() uint64
	// Settled reports that nothing is in flight: no transaction partly
	// assembled, everything emitted acknowledged.
	Settled() bool
}

// ServerClocked is a Replication that can say how far behind the primary it
// reads: the primary's clock on the latest frame, and when it was taken off
// the stream. Optional, so a source that cannot say -- a test's, or a
// recorded one -- reports no lag rather than a made-up one.
type ServerClocked interface {
	ServerClock() (sent, received time.Time)
}

// Monitor is an ordinary connection beside the stream. A streaming connection
// cannot answer queries, and the slot most needs looking at exactly when the
// stream is the thing that broke.
type Monitor interface {
	Observe(ctx context.Context, slot string) (retention.Observation, error)
	Sizes(ctx context.Context, publication string) (sizes.Estimate, error)
	Close(ctx context.Context) error
}

// Dialer reaches the database. Each call opens a fresh connection.
type Dialer interface {
	Identify(ctx context.Context) (Identity, error)
	// Replicate opens the stream from start (zero: the slot's own position).
	// settled, when non-nil, lets an idle slot advance; see
	// replication.Conn.SetSettled.
	Replicate(ctx context.Context, sourceID, lineage string, start uint64, settled func() bool) (Replication, error)
	Monitor(ctx context.Context) (Monitor, error)
}

// pgDialer is the Dialer for a real PostgreSQL.
type pgDialer struct {
	stream      *pgconn.Config // replication=database
	plain       *pgconn.Config
	slot        string
	publication string
}

// newDialer parses the database URL once for both connections.
//
// TLS is pgx's own behaviour plus two things: sslmode=verify-full when the
// URL does not say, because a monitoring agent that silently accepts any
// certificate is a monitoring agent that can be fed a fake stream; and the
// RDS bundle in the root pool, because most databases this will be pointed
// at are RDS and their chain is not in a system store.
func newDialer(databaseURL, slot, publication string) (*pgDialer, error) {
	if databaseURL == "" {
		return nil, errors.New("a database URL is required")
	}
	u, err := url.Parse(databaseURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return nil, fmt.Errorf("the database URL must be a postgres:// URL")
	}
	q, err := parseDSNQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("database URL: %w", err)
	}
	if q.Get("sslmode") == "" {
		q.Set("sslmode", "verify-full")
		u.RawQuery = encodeDSNQuery(q)
	}
	plain, err := pgconn.ParseConfig(u.String())
	if err != nil {
		return nil, fmt.Errorf("database URL: %w", err)
	}
	if plain.TLSConfig != nil {
		pool := plain.TLSConfig.RootCAs
		if pool == nil {
			if pool, err = x509.SystemCertPool(); err != nil {
				pool = x509.NewCertPool()
			}
		}
		if !pool.AppendCertsFromPEM(rdsBundle) {
			return nil, errors.New("the embedded RDS certificate bundle does not parse")
		}
		plain.TLSConfig.RootCAs = pool
	}
	stream := plain.Copy()
	if stream.RuntimeParams == nil {
		stream.RuntimeParams = map[string]string{}
	}
	stream.RuntimeParams["replication"] = "database"
	return &pgDialer{stream: stream, plain: plain, slot: slot, publication: publication}, nil
}

// Identify asks the server who it is.
//
// IDENTIFY_SYSTEM on the replication connection reports the same
// system_identifier pg_control_system() does, with the timeline beside it,
// and needs only the REPLICATION privilege the agent already has;
// pg_control_system() is superuser-only by default. server_version is read
// on the plain connection, as SHOW prints it.
func (d *pgDialer) Identify(ctx context.Context) (Identity, error) {
	id := Identity{Host: d.plain.Host, Port: int(d.plain.Port), Database: d.plain.Database, User: d.plain.User}

	rc, err := pgconn.ConnectConfig(ctx, d.stream)
	if err != nil {
		return id, fmt.Errorf("connect for IDENTIFY_SYSTEM: %w", err)
	}
	results, err := rc.Exec(ctx, "IDENTIFY_SYSTEM").ReadAll()
	rc.Close(ctx)
	if err != nil {
		return id, fmt.Errorf("identify system: %w", err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) < 2 {
		return id, errors.New("identify system: unexpected reply")
	}
	row := results[0].Rows[0]
	id.SystemIdentifier, id.Lineage = string(row[0]), string(row[1])
	if id.SystemIdentifier == "" || id.Lineage == "" {
		return id, errors.New("identify system: empty system identifier or timeline")
	}

	pc, err := pgconn.ConnectConfig(ctx, d.plain)
	if err != nil {
		return id, fmt.Errorf("connect for SHOW server_version: %w", err)
	}
	defer pc.Close(ctx)
	results, err = pc.Exec(ctx, "SHOW server_version").ReadAll()
	if err != nil {
		return id, fmt.Errorf("show server_version: %w", err)
	}
	if len(results) != 1 || len(results[0].Rows) != 1 || len(results[0].Rows[0]) < 1 {
		return id, errors.New("show server_version: unexpected reply")
	}
	id.ServerVersion = string(results[0].Rows[0][0])
	return id, nil
}

// RestoreSlot creates the configured slot when none of its name exists. It
// runs on the plain connection; pg_create_logical_replication_slot needs the
// REPLICATION privilege the agent streams with.
func (d *pgDialer) RestoreSlot(ctx context.Context) (created, publication bool, err error) {
	pc, err := pgconn.ConnectConfig(ctx, d.plain)
	if err != nil {
		return false, false, fmt.Errorf("connect: %w", err)
	}
	defer pc.Close(ctx)
	exists := func(sql, name string) (bool, error) {
		res := pc.ExecParams(ctx, sql, [][]byte{[]byte(name)}, nil, nil, nil).Read()
		if res.Err != nil {
			return false, res.Err
		}
		if len(res.Rows) != 1 || len(res.Rows[0]) != 1 {
			return false, errors.New("unexpected reply")
		}
		return string(res.Rows[0][0]) == "t", nil
	}
	if publication, err = exists(`SELECT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = $1)`, d.publication); err != nil {
		return false, false, fmt.Errorf("look for the publication: %w", err)
	}
	have, err := exists(`SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`, d.slot)
	if err != nil || have {
		return false, publication, err
	}
	res := pc.ExecParams(ctx, `SELECT pg_create_logical_replication_slot($1, 'pgoutput')`,
		[][]byte{[]byte(d.slot)}, nil, nil, nil).Read()
	if res.Err != nil {
		return false, publication, res.Err
	}
	return true, publication, nil
}

// liveSource is a pgoutput source over a replication connection, with the
// connection's liveness beside it.
type liveSource struct {
	*pgoutput.Source
	conn *replication.Conn
}

func (s *liveSource) Liveness() (time.Time, time.Time)    { return s.conn.Liveness() }
func (s *liveSource) CaughtUp() time.Time                 { return s.conn.CaughtUp() }
func (s *liveSource) ServerClock() (time.Time, time.Time) { return s.conn.ServerClock() }

func (d *pgDialer) Replicate(ctx context.Context, sourceID, lineage string, start uint64, settled func() bool) (Replication, error) {
	conn, err := replication.Connect(ctx, replication.Options{
		Config: d.stream, Slot: d.slot, Publication: d.publication, StartLSN: start,
	})
	if err != nil {
		return nil, err
	}
	src := pgoutput.NewSource(sourceID, lineage, conn)
	if settled != nil {
		// NewSource registered the source's own rule; the agent's is stricter
		// and replaces it.
		conn.SetSettled(settled)
	}
	return &liveSource{Source: src, conn: conn}, nil
}

// pgMonitor is one plain connection answering both the slot query and the
// size sample.
type pgMonitor struct {
	pg  *pgconn.PgConn
	ret *retention.Monitor
}

func (m *pgMonitor) Observe(ctx context.Context, slot string) (retention.Observation, error) {
	return m.ret.Observe(ctx, slot)
}

func (m *pgMonitor) Sizes(ctx context.Context, publication string) (sizes.Estimate, error) {
	return sizes.Sample(ctx, sizes.Conn{PG: m.pg}, publication)
}

func (m *pgMonitor) Close(ctx context.Context) error { return m.ret.Close(ctx) }

func (d *pgDialer) Monitor(ctx context.Context) (Monitor, error) {
	pg, err := pgconn.ConnectConfig(ctx, d.plain)
	if err != nil {
		return nil, fmt.Errorf("connect for monitoring: %w", err)
	}
	return &pgMonitor{pg: pg, ret: retention.Adopt(pg)}, nil
}

// lsn renders a position the way PostgreSQL prints one.
func lsn(v uint64) evidence.Position {
	return evidence.Position{Raw: fmt.Sprintf("%X/%X", uint32(v>>32), uint32(v)), Ordinal: v}
}

// hostOf is the agent's default name: what the URL points at.
func hostOf(databaseURL string) string {
	u, err := url.Parse(databaseURL)
	if err != nil || u.Host == "" {
		return "postgres"
	}
	return strings.TrimSpace(u.Hostname())
}
