package replication

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// Options configures a replication connection.
type Options struct {
	// ConnString is an ordinary libpq connection string or URL. The replication
	// parameter is set by Connect and any value here for it is overridden.
	ConnString string

	// Config, when set, is used in place of ConnString. It exists for callers
	// whose credentials and TLS roots cannot be expressed as a string: a
	// short-lived token minted per connection, a CA bundle held in memory.
	// It must come from pgconn.ParseConfig, which pgconn requires.
	Config *pgconn.Config

	// Slot is an existing logical replication slot using the pgoutput plugin.
	// This package never creates or drops one: a slot is what holds WAL on the
	// server, so creating one is an operational act with a disk-space
	// consequence, and dropping one destroys the client's place in the stream.
	Slot string

	// Publication names the publication whose tables are streamed.
	Publication string

	// StartLSN is where to resume. Zero asks the server for the slot's own
	// confirmed position, which is the correct resume point after a restart --
	// it is the last thing this client durably stored and acknowledged.
	StartLSN uint64
}

// ErrClosed is returned by Next and Confirm once Close has been called. It is a
// distinct error rather than io.EOF because an ended stream and a closed client
// are different events: the first means the server has no more to say, the second
// means we stopped listening.
var ErrClosed = errors.New("the replication connection is closed")

// Conn is a live replication stream. It implements pgoutput.Transport.
type Conn struct {
	pg *pgconn.PgConn

	// recv and send are the two things this type does to a socket, as function
	// fields rather than direct calls on pg.
	//
	// They exist so the keepalive rule below can be tested without a database.
	// That rule is the most consequential line in the package and its failure is
	// invisible from above -- a test that only reads envelopes cannot see it --
	// so it is worth a seam. This is the same trade pgoutput.Transport already
	// makes one layer up.
	recv func(context.Context) (pgproto3.BackendMessage, error)
	send func([]byte) error

	// query issues a simple query and flushes it. START_REPLICATION goes through
	// here rather than straight to the frontend so the handshake is testable:
	// a refused handshake reported as success streams nothing while looking
	// healthy, and that mutation survived the suite until this seam existed.
	query func(string) error

	// shutdown closes the underlying socket. It is a field for the same reason
	// the others are: without it, "Close never actually closes anything" is a
	// mutation no test without a database can kill, and it survived one.
	shutdown func(context.Context) error

	// mu guards confirmed, closed, and every write to the server -- including the
	// Terminate that Close sends, which an earlier version of this comment
	// claimed and the code did not do. That omission was a real data race on the
	// protocol write buffer, found by review: Close's Terminate and Confirm's
	// standby status update wrote the same unsynchronised slice header.
	//
	// The position and the bytes belong under one lock for a second reason: a
	// status update must not be built from a position another goroutine changes
	// before the bytes reach the wire, or a later, larger acknowledgement arrives
	// behind an earlier, smaller one and asks the server to rewind.
	//
	// Receiving runs concurrently with sending, which is what a full-duplex
	// CopyBoth stream is for. Only senders contend.
	mu sync.Mutex

	// confirmed is the last position handed to Confirm. It is the ONLY position
	// this connection will ever report to the server -- see answerKeepalive.
	confirmed uint64

	// settled, when set, lets an idle slot advance. See SetSettled.
	settled func() bool

	// closed makes Close idempotent. pgconn's own Close is not safe to call
	// twice concurrently: both callers pass its status check and both reach a
	// close of the same channel.
	closed bool

	// receiving counts the goroutines currently inside a receive. Close waits on
	// it, so the socket is never closed underneath an in-flight Next -- which
	// races pgconn's connection state, and is exactly what pgoutput.Source does:
	// it parks a goroutine in Next while another calls Close.
	receiving sync.WaitGroup

	// endLife is cancelled by Close to make a parked receive return. Without it,
	// waiting for the receive to finish would deadlock against a server that is
	// simply quiet.
	lifetime context.Context
	endLife  context.CancelFunc

	// now is time.Now, replaceable so a test can assert on the encoded timestamp.
	now func() time.Time

	// lastHeard is when ANYTHING last arrived from the server; lastData is when
	// a transaction last did.
	//
	// The gap between them is the only thing that distinguishes a QUIET DATABASE
	// from a BROKEN STREAM, and from every layer above they are identical: both
	// produce no envelopes. That ambiguity is why the design says a source must
	// report degraded rather than healthy while receiving nothing -- but a
	// genuinely idle database legitimately sends no transactions for hours, and
	// alerting on that is how a monitor gets muted.
	//
	// PostgreSQL settles it. A replication connection carries primary keepalives
	// whether or not there is data, so a server that is up and a client that is
	// connected keep lastHeard moving while lastData stands still. Nothing
	// arriving AT ALL is a different fact, and it is the one worth waking someone
	// for.
	//
	// Guarded by mu with everything else. Reading a time.Time is not atomic.
	lastHeard time.Time
	lastData  time.Time

	// serverSent is the primary's clock on the latest frame that carried one,
	// and serverSentHeard when this client took that frame off the socket:
	// the two halves of ServerClock. Guarded by mu.
	serverSent      time.Time
	serverSentHeard time.Time

	// target is where the server's log ended when the stream was opened, and
	// caughtUp is when a keepalive first reported the stream past it. Zero
	// target means the server would not say, and caughtUp then stays zero.
	//
	// It answers the one question lastData cannot after a restart: has this
	// connection read everything that was written before it opened? Until it
	// has, silence is a backlog still being decoded; after, it is a quiet
	// database. An agent that restarted with a window open needs the second
	// to close it, and without it a quiet database never closed the window,
	// never accepted it, never advanced the slot, and lost the slot to
	// max_slot_wal_keep_size 2h41m later (orders-uat, 2026-10-01).
	//
	// Both guarded by mu.
	target   uint64
	caughtUp time.Time

	// lastSent is when a standby status update last went out, by any path.
	// keepStatus reads it to decide whether the server has heard from us
	// recently enough. It is the real clock, not c.now: c.now is replaced by a
	// fixed instant in tests, and a fixed "now" would never look overdue.
	//
	// statusErr is the error a periodic update failed with. Next returns it,
	// because Next is what the caller is waiting in, and a stream that can no
	// longer tell the server it is alive is a stream about to be cut.
	//
	// Both guarded by mu.
	lastSent  time.Time
	statusErr error

	// status is the keepStatus goroutine, which Close waits for.
	status sync.WaitGroup

	// writeDeadline bounds each standby status update on the socket. Every
	// status write holds mu, and Close takes mu, so a write stalled on a
	// half-open connection with its send buffer full would otherwise hold
	// Close for as long as the kernel keeps the connection. Nil means no
	// deadline, which is what a scripted test server needs.
	writeDeadline func(time.Time) error
}

// statusWriteTimeout is how long one standby status update may take to reach
// the socket. A healthy write is a copy into the send buffer and takes
// microseconds; one that takes this long is a connection that is gone.
const statusWriteTimeout = DefaultStatusInterval

// DefaultStatusInterval is the longest this connection goes without telling the
// server it is alive. It is pg_recvlogical's default --status-interval.
const DefaultStatusInterval = 10 * time.Second

// statusInterval is how often to send a standby status update against a
// server whose wal_sender_timeout is timeout: the default, or a third of the
// timeout where that is shorter, so two updates can be late and the third
// still arrives in time. Zero disables the server's timeout, and the default
// applies.
func statusInterval(timeout time.Duration) time.Duration {
	if timeout > 0 && timeout/3 < DefaultStatusInterval {
		return timeout / 3
	}
	return DefaultStatusInterval
}

// parseGUCDuration reads a time setting as SHOW prints it: "60s", "1min",
// "500ms", "0". A bare number is in milliseconds, wal_sender_timeout's unit.
func parseGUCDuration(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	i := strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' })
	if i == 0 {
		return 0, fmt.Errorf("%q is not a duration", s)
	}
	num, unit := s, "ms"
	if i > 0 {
		num, unit = s[:i], strings.TrimSpace(s[i:])
	}
	n, err := strconv.ParseInt(num, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a duration: %w", s, err)
	}
	scale := map[string]time.Duration{
		"us": time.Microsecond, "ms": time.Millisecond, "s": time.Second,
		"min": time.Minute, "h": time.Hour, "d": 24 * time.Hour,
	}[unit]
	if scale == 0 {
		return 0, fmt.Errorf("%q has an unknown unit %q", s, unit)
	}
	return time.Duration(n) * scale, nil
}

// Connect opens a replication connection and starts the stream.
func Connect(ctx context.Context, opts Options) (*Conn, error) {
	if opts.Slot == "" || opts.Publication == "" {
		return nil, fmt.Errorf("a slot and a publication are both required")
	}

	cfg := opts.Config
	if cfg == nil {
		var err error
		cfg, err = pgconn.ParseConfig(opts.ConnString)
		if err != nil {
			return nil, fmt.Errorf("connection string: %w", err)
		}
	} else {
		// The caller keeps its Config; this one is about to be mutated.
		cfg = cfg.Copy()
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	// Without this the server opens an ordinary session and START_REPLICATION is
	// a syntax error, which reads like a typo rather than a missing parameter.
	cfg.RuntimeParams["replication"] = "database"

	pg, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}

	c := newConn(
		pg.ReceiveMessage,
		pg.Frontend().SendUnbufferedEncodedCopyData,
		func(sql string) error {
			pg.Frontend().SendQuery(&pgproto3.Query{String: sql})
			return pg.Frontend().Flush()
		},
		pg.Close,
	)
	c.pg = pg
	c.writeDeadline = pg.Conn().SetWriteDeadline

	// The server's timeout decides how often to say we are alive. It is read
	// here, before the stream starts, because SHOW is an ordinary command on a
	// replication connection only until START_REPLICATION. A server that will
	// not say gets the default, which is well inside PostgreSQL's own (60 s).
	interval := DefaultStatusInterval
	if res, err := pg.Exec(ctx, "SHOW wal_sender_timeout").ReadAll(); err == nil &&
		len(res) == 1 && len(res[0].Rows) == 1 && len(res[0].Rows[0]) == 1 {
		if timeout, err := parseGUCDuration(string(res[0].Rows[0][0])); err == nil {
			interval = statusInterval(timeout)
		}
	}

	// Where the server's log ends, read for the same reason and at the same
	// point as the timeout: IDENTIFY_SYSTEM is a command only until the stream
	// starts. A server that will not say leaves CaughtUp zero, which is the
	// behaviour from before it existed.
	if res, err := pg.Exec(ctx, "IDENTIFY_SYSTEM").ReadAll(); err == nil &&
		len(res) == 1 && len(res[0].Rows) == 1 && len(res[0].Rows[0]) >= 3 {
		if pos, err := parseLSN(string(res[0].Rows[0][2])); err == nil {
			c.target = pos
		}
	}

	if err := c.start(ctx, opts); err != nil {
		c.endLife()
		pg.Close(ctx)
		return nil, err
	}
	c.keepStatus(interval)
	return c, nil
}

// keepStatus sends a standby status update whenever interval has passed
// without one, for as long as the connection lives.
//
// Without it the connection speaks only when it confirms a position or answers
// a keepalive, and neither happens while a consumer is busy. Draining a
// backlog, the position the agent may confirm does not move, so nothing calls
// Confirm; and the keepalive asking for a reply waits in the socket behind the
// data until the consumer reaches it. On blue-stack dev a 1.1 GB backlog was
// cut every two minutes with "terminating walsender process due to replication
// timeout" and almost none of it was read (#9).
//
// It sends the last confirmed position, exactly what answerKeepalive sends,
// and never the server's walEnd: saying we are alive releases nothing.
//
// It ASKS FOR A REPLY. A walsender pings only a client that has gone quiet, and
// this one never does, so without the request a caught-up stream on a quiet
// database hears nothing from the server until its log next moves -- minutes,
// on RDS -- and lastHeard, the only thing that tells a quiet database from a
// dead stream, went stale on a healthy connection. orders-uat read "degraded:
// nothing heard from the server" most of every idle stretch until this was set.
// The reply is a keepalive without a request of its own, so nothing loops.
func (c *Conn) keepStatus(interval time.Duration) {
	c.mu.Lock()
	c.lastSent = time.Now()
	c.mu.Unlock()

	c.status.Add(1)
	go func() {
		defer c.status.Done()
		// Ticking at half the interval bounds the longest silence at one and
		// a half intervals, however a Confirm in between moved lastSent.
		tick := time.NewTicker(interval / 2)
		defer tick.Stop()
		for {
			select {
			case <-c.lifetime.Done():
				return
			case <-tick.C:
			}
			c.mu.Lock()
			if c.closed {
				c.mu.Unlock()
				return
			}
			var err error
			if time.Since(c.lastSent) >= interval {
				err = c.sendStatusLocked(c.confirmed, true)
				if err != nil {
					c.statusErr = err
				}
			}
			c.mu.Unlock()
			if err != nil {
				return
			}
		}
	}()
}

// newConn wires the parts every Conn needs regardless of where its bytes come
// from. It exists because Next and Close both dereference lifetime, so a Conn
// built by a struct literal that forgot it panics -- which is what a test helper
// did the moment the field was introduced.
func newConn(
	recv func(context.Context) (pgproto3.BackendMessage, error),
	send func([]byte) error,
	query func(string) error,
	shutdown func(context.Context) error,
) *Conn {
	lifetime, endLife := context.WithCancel(context.Background())
	return &Conn{
		recv:     recv,
		send:     send,
		query:    query,
		shutdown: shutdown,
		now:      time.Now,
		lifetime: lifetime,
		endLife:  endLife,
	}
}

// start issues START_REPLICATION and waits for the server to enter CopyBoth.
func (c *Conn) start(ctx context.Context, opts Options) error {
	// The slot name and publication are identifiers the caller supplies, and this
	// is string-built SQL on a replication connection, which has no placeholder
	// support. Reject anything that is not a plain identifier rather than quote
	// it: the set of legal slot names is already narrow (PostgreSQL allows only
	// lower-case letters, digits and underscore), so refusing is not a
	// restriction anyone will notice, and it removes the injection question
	// entirely instead of answering it.
	if err := plainIdentifier("slot", opts.Slot); err != nil {
		return err
	}
	if err := plainIdentifier("publication", opts.Publication); err != nil {
		return err
	}

	sql := fmt.Sprintf(
		"START_REPLICATION SLOT %s LOGICAL %s (proto_version '1', publication_names '%s')",
		opts.Slot, formatLSN(opts.StartLSN), opts.Publication)

	c.mu.Lock()
	err := c.query(sql)
	c.mu.Unlock()
	if err != nil {
		return fmt.Errorf("send START_REPLICATION: %w", err)
	}

	for {
		msg, err := c.recv(ctx)
		if err != nil {
			return fmt.Errorf("awaiting the start of the stream: %w", err)
		}
		switch m := msg.(type) {
		case *pgproto3.CopyBothResponse:
			return nil // the stream is open
		case *pgproto3.ErrorResponse:
			return fmt.Errorf("START_REPLICATION refused: %w", pgconn.ErrorResponseToPgError(m))
		case *pgproto3.NoticeResponse:
			// Notices are informational and arrive before the stream opens.
		default:
			return fmt.Errorf(
				"unexpected %T before the stream opened; refusing to read a stream "+
					"whose start was not observed", m)
		}
	}
}

// Next returns the next pgoutput message.
//
// Keepalives are consumed here rather than passed up, because they are transport
// bookkeeping and carry no evidence. Answering one is the subtle part -- see
// answerKeepalive.
func (c *Conn) Next(ctx context.Context) ([]byte, error) {
	// Enrol under the lock so Close cannot begin waiting between the check and
	// the Add. Once enrolled, Close will wait for this call to return before it
	// touches the socket.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if c.statusErr != nil {
		err := c.statusErr
		c.mu.Unlock()
		return nil, fmt.Errorf("keeping the stream alive: %w", err)
	}
	c.receiving.Add(1)
	c.mu.Unlock()
	defer c.receiving.Done()

	// Return when EITHER the caller cancels or the connection is closed. Without
	// the second, Close would wait forever on a receive parked against a quiet
	// server -- which is the normal state of a database nobody is writing to.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.lifetime, cancel)()

	for {
		msg, err := c.recv(ctx)
		if err != nil {
			if c.lifetime.Err() != nil {
				return nil, ErrClosed
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.mu.Lock()
			statusErr := c.statusErr
			c.mu.Unlock()
			if statusErr != nil {
				return nil, fmt.Errorf("receive: %w (after keeping the stream alive failed: %w)", err, statusErr)
			}
			return nil, fmt.Errorf("receive: %w", err)
		}

		switch m := msg.(type) {
		case *pgproto3.CopyData:
			f, err := parseFrame(m.Data)
			if err != nil {
				return nil, err
			}
			c.heard(f.kind == kindXLogData, f.serverClock)

			switch f.kind {
			case kindXLogData:
				return f.payload, nil
			case kindKeepalive:
				c.reached(f.walEnd)
				advanced, err := c.advanceIfSettled(f.walEnd)
				if err != nil {
					return nil, fmt.Errorf("advancing an idle slot: %w", err)
				}
				if f.replyRequested && !advanced {
					if err := c.answerKeepalive(); err != nil {
						return nil, fmt.Errorf("answering a keepalive: %w", err)
					}
				}
			}

		case *pgproto3.ErrorResponse:
			return nil, pgconn.ErrorResponseToPgError(m)

		case *pgproto3.CopyDone:
			return nil, io.EOF

		case *pgproto3.NoticeResponse, *pgproto3.ParameterStatus:
			// Informational, and legal at any point in the stream.

		default:
			return nil, fmt.Errorf(
				"unexpected %T on the replication stream; a message this client does "+
					"not understand is not stepped over", m)
		}
	}
}

// heard records that the server said something, whether it was data, and
// the primary's clock when it sent it.
func (c *Conn) heard(wasData bool, serverClock int64) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastHeard = now
	if wasData {
		c.lastData = now
	}
	if sent := serverTime(serverClock); !sent.IsZero() {
		c.serverSent, c.serverSentHeard = sent, now
	}
}

// ServerClock reports the primary's clock on the latest frame that carried
// one -- when the primary sent it -- and when this client took that frame
// off the stream. Their difference is how far behind the primary this
// client reads, give or take the skew between the two clocks. A frame
// waiting in the socket while the consumer is busy is taken late, so a
// backlog shows as lag. Both are zero until a frame has arrived.
//
// A measurement, like Liveness: what lag is too much is the caller's call.
func (c *Conn) ServerClock() (sent, received time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.serverSent, c.serverSentHeard
}

// Liveness reports when the server was last heard from at all, and when a
// transaction last arrived.
//
// It is deliberately a MEASUREMENT and not a verdict. What counts as degraded is
// a policy question with a real cost either way -- too tight and an idle
// overnight database pages somebody, too loose and a stream that died at 02:00
// is noticed at 09:00 -- and it depends on the customer's write pattern, which
// this package cannot see. Callers get the two facts and decide.
//
// Both are zero before anything arrives, which is honest: a connection that has
// just opened has heard nothing, and reporting the connect time here would let a
// stream that never delivered a single frame look freshly healthy.
func (c *Conn) Liveness() (lastHeard, lastData time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastHeard, c.lastData
}

// CaughtUp is when this connection was first told the stream had passed the
// end of the server's log as it stood when the stream opened: zero until
// then, and for ever when the server would not say where that was.
//
// From that moment, no data means no transaction committed for this
// publication, not one still waiting behind a backlog. A keepalive's walEnd is
// a position the walsender has decoded through, and it sends every
// transaction that commits below a position before it reports that position.
func (c *Conn) CaughtUp() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.caughtUp
}

// reached records that the server has decoded through walEnd.
func (c *Conn) reached(walEnd uint64) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.target != 0 && c.caughtUp.IsZero() && walEnd >= c.target {
		c.caughtUp = now
	}
}

// answerKeepalive replies with the last position Confirm was given, and NOT with
// the server's walEnd from the keepalive itself.
//
// Replying with walEnd is the obvious implementation and it silently destroys
// evidence: it tells the server everything up to there is safely stored, so the
// server frees that WAL, while the ledger may hold none of it. That is the same
// permanent gap as acknowledging on receipt -- except it happens on the server's
// timer, so no test that only reads envelopes would ever see it, and in
// production it would look like a database that was simply quiet.
//
// Zero is the correct answer before anything is confirmed. The server reads it
// as "this client has stored nothing", which is true, and holds the WAL.
func (c *Conn) answerKeepalive() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sendStatusLocked(c.confirmed, false)
}

// SetSettled lets the connection advance an IDLE slot.
//
// answerKeepalive's rule is that the server is only ever told a position
// something was durably stored up to. On a quiet database that rule, alone,
// starves the slot: nothing is stored, so nothing is confirmed, so the server
// retains write-ahead log for ever on our account. It is not a corner case.
// Measured against an idle RDS instance with the stream up and healthy, the
// slot's retained log grew 64 MB every five minutes, from the server's own
// housekeeping, and would have crossed max_slot_wal_keep_size and been LOST
// within hours: exactly the coverage gap this product exists to report, caused
// by the product. With no cap it fills the customer's disk.
//
// settled reports that the caller holds nothing in flight: no transaction is
// partly received, and everything it ever emitted has been durably stored and
// acknowledged. When that is true at the moment a keepalive arrives, the
// keepalive's walEnd is safe to confirm. A logical walsender sends every
// transaction that commits below a position before it reports that position,
// and the connection is ordered, so anything of ours below walEnd has already
// been received, and settled says all of it is stored. The only log released
// is log that held nothing for this publication.
//
// It is opt-in. With no settled function the connection behaves exactly as
// upstream wrote it.
func (c *Conn) SetSettled(settled func() bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.settled = settled
}

// advanceIfSettled confirms walEnd when nothing is in flight, and reports
// whether it did. settled is called without mu held: it takes the caller's own
// lock, and the caller's Acknowledge path takes mu through Confirm.
func (c *Conn) advanceIfSettled(walEnd uint64) (bool, error) {
	c.mu.Lock()
	settled := c.settled
	c.mu.Unlock()
	if settled == nil || !settled() {
		return false, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || walEnd <= c.confirmed {
		return false, nil
	}
	c.confirmed = walEnd
	return true, c.sendStatusLocked(c.confirmed, false)
}

// Confirm tells the server it may release WAL up to lsn.
//
// Callers must have durably stored everything up to lsn first. internal/pipeline
// is what enforces that, and it takes the position from the ledger rather than
// from the envelope in hand.
// The context is honoured up to the point of the write and no further: the
// underlying send has no deadline, so a full socket buffer blocks regardless.
// Saying so is better than a signature that implies otherwise.
func (c *Conn) Confirm(ctx context.Context, lsn uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return ErrClosed
	}

	// Never move backwards. A retry or a late acknowledgement arriving out of
	// order would otherwise ask the server to rewind its idea of what is stored,
	// and the server is entitled to act on the smaller number.
	if lsn > c.confirmed {
		c.confirmed = lsn
	}
	return c.sendStatusLocked(c.confirmed, false)
}

// sendStatusLocked writes a standby status update. The caller must hold mu; the
// position and the bytes on the wire must not be separated by another sender.
func (c *Conn) sendStatusLocked(lsn uint64, replyRequested bool) error {
	body := standbyStatus(lsn, c.now().UnixMicro(), replyRequested)

	buf, err := (&pgproto3.CopyData{Data: body}).Encode(nil)
	if err != nil {
		return fmt.Errorf("encoding a standby status update: %w", err)
	}

	if c.writeDeadline != nil {
		if err := c.writeDeadline(time.Now().Add(statusWriteTimeout)); err != nil {
			return fmt.Errorf("bounding a standby status update: %w", err)
		}
		// Only the write deadline, and cleared at once: pgconn sets the
		// connection's deadlines itself to cancel a receive, and a write
		// deadline left behind would fail the next write it never meant to.
		// A failure to clear changes nothing: the next write sets it again.
		defer func() { _ = c.writeDeadline(time.Time{}) }()
	}
	if err := c.send(buf); err != nil {
		return fmt.Errorf("sending a standby status update: %w", err)
	}
	c.lastSent = time.Now()
	return nil
}

// Close ends the stream. It does not drop the slot: the slot is what lets a
// restarted client resume from where it stopped, and dropping it on shutdown
// would mean every restart begins blind.
//
// The ordering here is the whole content of the function. An in-flight Next must
// return BEFORE the socket is closed, or the two race pgconn's connection state;
// and the Terminate this sends must not interleave with a Confirm writing a
// standby status update to the same buffer. Both were confirmed data races.
func (c *Conn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	c.mu.Unlock()

	// Cancel first, then wait: a receive parked on a quiet server would otherwise
	// never return and this would hang on shutdown.
	c.endLife()
	c.receiving.Wait()
	c.status.Wait()

	if c.shutdown == nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Held for the same reason every other send holds it: pg.Close writes a
	// Terminate message through the same frontend Confirm uses.
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.shutdown(ctx)
}

// parseLSN reads a position as PostgreSQL prints one: two 32-bit halves in
// hex, separated by a slash.
func parseLSN(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	slash := strings.IndexByte(s, '/')
	if slash < 0 {
		return 0, fmt.Errorf("%q is not a position: expected two halves separated by /", s)
	}
	high, err := strconv.ParseUint(s[:slash], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("%q: high half: %w", s, err)
	}
	low, err := strconv.ParseUint(s[slash+1:], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("%q: low half: %w", s, err)
	}
	return high<<32 | low, nil
}

// formatLSN renders a position the way the replication protocol expects it,
// as two 32-bit halves in hex separated by a slash.
func formatLSN(lsn uint64) string {
	return fmt.Sprintf("%X/%X", uint32(lsn>>32), uint32(lsn))
}

// plainIdentifier accepts only lower-case letters, digits and underscore --
// exactly what PostgreSQL permits in a slot name.
func plainIdentifier(what, s string) error {
	if s == "" {
		return fmt.Errorf("%s is empty", what)
	}
	const allowed = "abcdefghijklmnopqrstuvwxyz0123456789_"
	for _, r := range s {
		if !strings.ContainsRune(allowed, r) {
			return fmt.Errorf(
				"%s %q contains %q; only lower-case letters, digits and underscore are accepted",
				what, s, r)
		}
	}
	return nil
}
