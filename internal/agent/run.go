// Package agent is the forever loop that watches one PostgreSQL database and
// reports judged windows to a server.
//
// It is quell-stream's connector, the windower, and a slot observer, run
// together for as long as the process lives, with one rule joining them that
// neither command had: the replication slot is acknowledged only up to
// positions the SERVER has accepted a window for. quell-stream acknowledges
// once its own ledger is durable, which is the right rule when the ledger is
// the record. Here the ledger is a working file on a customer host, and the
// record is the server's; write-ahead log is released only for evidence the
// record holds a verdict on.
//
// What leaves the host: registrations, heartbeats, size samples, judged
// windows with their findings, coverage gaps and retention observations. No
// row content, and no keys: the ledger itself holds only minimised evidence.
package agent

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/coverage"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/minimize"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/scanfixture"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/supervisor"
	"github.com/elastio/database-monitoring-agent/internal/window"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

// Intervals are how often the agent does each of its periodic jobs.
type Intervals struct {
	Tick    time.Duration // read the ledger and close due windows
	Observe time.Duration // look at the slot, sample sizes
	// Keepalive is how stale "last heard" may be and still mean connected.
	// Past it the heartbeat says degraded; past twice it the agent closes
	// the stream and reconnects (silenceWatch). A stream that has heard
	// nothing at all is measured from when it opened.
	Keepalive time.Duration
	// Heartbeat overrides the interval the server hands out. Zero means the
	// server's, which is what a deployment wants; a test wants a short one.
	Heartbeat time.Duration
}

// DefaultIntervals: Keepalive is PostgreSQL's default wal_sender_timeout. A
// server that has not dropped the connection has sent something within that
// long, so silence past it means the stream is connected in name only. That
// holds because the connection asks for a reply on every periodic status
// update: a walsender pings only a client that has gone quiet, and since #9
// this one never does (replication.Conn.keepStatus).
//
// A minute is also four times the longest a healthy stream goes without
// hearing a reply: the status update asks for one at least every ten
// seconds, and is sent within half that again (replication.Conn.keepStatus).
// So a minute of silence is never a quiet database, and the reconnect at two
// minutes is never a healthy stream being cut.
func DefaultIntervals() Intervals {
	return Intervals{Tick: 5 * time.Second, Observe: time.Minute, Keepalive: time.Minute}
}

// reconnectAfter is how long a live stream may hear nothing before the agent
// closes it and opens another: twice Keepalive. The first Keepalive of
// silence is reported as degraded; the second is so the server's heartbeats
// carry that degraded state before the agent acts on it. A reconnect that
// works at once would otherwise leave no trace outside the agent's own log.
func (iv Intervals) reconnectAfter() time.Duration { return 2 * iv.Keepalive }

// retainedBudget is the slot size past which retention is reported as over
// budget. A reporting threshold only: nothing here ever acts on a slot.
const retainedBudget = 10 << 30

// Config is everything Run needs.
type Config struct {
	ServerURL   string
	APIKey      string
	DatabaseURL string
	Slot        string
	Publication string
	// AgentName is what the UI shows. Empty means the database host.
	AgentName  string
	LedgerPath string
	// HashSecret keys the minimiser. Empty means one is generated on first
	// start and kept beside the ledger; see hashSecret for why it must be
	// stable across restarts.
	HashSecret   []byte
	AgentVersion string

	Policy    window.Policy // zero means window.DefaultPolicy
	Intervals Intervals     // zero means DefaultIntervals
	Log       *log.Logger   // nil means stderr

	// Resources is what the agent was given to run in, as the command found
	// it. It sets the budget for one open transaction and is reported in the
	// heartbeat. Zero means nothing was found.
	Resources Resources

	// TransactionBudget overrides the budget Resources imply, in bytes of
	// one open transaction held; see Resources.Budget. Zero means derived.
	// For tests, which need a budget small enough to cross with a few rows.
	TransactionBudget int64

	// ContentAnalysis, when set, asks Elastio's encryption detector what the
	// values each window rewrote now are. Nil turns it off, which is the
	// default: it is the one part of the agent that holds row contents,
	// in memory and briefly, and so it is opted into.
	ContentAnalysis *ContentAnalysis

	// OnDemandED authorizes an independent, paced SQL reader in this deployment.
	OnDemandED bool
	ScanOnly   bool
	// TeradataIncludeSystem lists Teradata system databases in discovery.
	TeradataIncludeSystem bool
	ParentAgentID         string
	ScanGate              chan struct{}

	// RebindAllowHostChange lets a rebind move this database's record
	// although its host or port changed: the operator's word that it was
	// restored to a new endpoint. See register.
	RebindAllowHostChange bool

	// LearnFor is the learning period of the deletion detector's per-relation
	// profile (rules.Profile), kept beside the ledger. Zero turns learning
	// off. The command defaults it to rules.DefaultLearnFor.
	LearnFor time.Duration

	// Seams for tests. Nil means the real thing.
	Dialer Dialer
	Client *Client
}

// ContentAnalysis is how the agent reaches Elastio's encryption detector (ED).
//
// Values are sampled from each rewritten row as it is decoded, BEFORE the row
// is minimised, and held in memory (content.Collector) -- never in the ledger,
// never sent to the server. When a window closes, its sample is written to
// ScratchDir, which ED shares at the same path, ED is asked, and the files are
// removed. Only the verdict leaves the agent, as part of the finding.
type ContentAnalysis struct {
	// Addr is ED's gRPC address, host:port. In the Fargate task it is the
	// sidecar, 127.0.0.1:50051.
	Addr string
	// ScratchDir is where a sample is written for ED to read. Task-local
	// storage, never the ledger's.
	ScratchDir string
	// ColumnBytes and TotalBytes bound what is held in memory: per column,
	// and altogether. Zero means content.DefaultColumnBytes and
	// content.DefaultTotalBytes.
	ColumnBytes, TotalBytes int

	// Detector replaces the gRPC client, for tests.
	Detector content.Detector
}

// Resources is the memory and CPU the agent runs with.
type Resources struct {
	// MemoryLimitBytes is the task's or container's memory limit, zero when
	// none was found.
	MemoryLimitBytes int64
	// GoMemoryLimitBytes is the Go runtime's soft limit in force, zero when
	// none is set.
	GoMemoryLimitBytes int64
	// CPUMillis is thousandths of a vCPU, zero when unknown.
	CPUMillis int64
	// PeakRSS reports the most memory the process has held resident since
	// it started. Nil, or ok false, means it cannot be read here.
	PeakRSS func() (int64, bool)
}

// Budget is how many bytes of one open transaction the agent holds before it
// counts the transaction instead: sizing.TransactionPercent of the Go memory
// limit, of the one the task's limit implies when none is set, and of the
// smallest task's when there is neither. Never zero: an agent that cannot
// see its limit is exactly the one that must not hold without bound.
func (r Resources) Budget() int64 {
	switch {
	case r.GoMemoryLimitBytes > 0:
		return sizing.Budget(r.GoMemoryLimitBytes)
	case r.MemoryLimitBytes > 0:
		return sizing.Budget(sizing.GoLimit(r.MemoryLimitBytes))
	}
	return sizing.TaskBudget(sizing.AssumedTaskMiB)
}

// Run watches the database until ctx ends. It returns nil on cancellation and
// an error only for the things that cannot be retried: a protocol the agent
// does not speak, a database name another server already owns, a ledger that
// cannot be opened.
func Run(ctx context.Context, cfg Config) error {
	if cfg.ScanGate == nil {
		cfg.ScanGate = make(chan struct{}, 1)
	}
	if cfg.Log == nil {
		cfg.Log = log.New(os.Stderr, "", log.LstdFlags)
	}
	if cfg.Policy == (window.Policy{}) {
		cfg.Policy = window.DefaultPolicy()
	}
	if cfg.Intervals == (Intervals{}) {
		cfg.Intervals = DefaultIntervals()
	}
	if cfg.ScanOnly {
		return runScanOnly(ctx, cfg)
	}
	if cfg.Slot == "" || cfg.Publication == "" {
		return errors.New("a slot and a publication are both required; this agent never creates either")
	}
	if cfg.LedgerPath == "" {
		return errors.New("a ledger path is required; the slot is acknowledged only for evidence the ledger holds")
	}

	dialer := cfg.Dialer
	if dialer == nil {
		d, err := newDialer(cfg.DatabaseURL, cfg.Slot, cfg.Publication)
		if err != nil {
			return err
		}
		dialer = d
	}
	client := cfg.Client
	if client == nil {
		if cfg.ServerURL == "" || cfg.APIKey == "" {
			return errors.New("a server URL and an API key are both required")
		}
		client = NewClient(cfg.ServerURL, cfg.APIKey, cfg.AgentVersion)
	}
	led, err := ledger.OpenFile(cfg.LedgerPath)
	if err != nil {
		return err
	}
	defer led.Close()
	secret, err := hashSecret(cfg.HashSecret, cfg.LedgerPath, cfg.Log)
	if err != nil {
		return err
	}

	r := &runtime{cfg: cfg, dialer: dialer, client: client, led: led, log: cfg.Log,
		toggle: make(chan struct{}, 1), resample: make(chan struct{}, 1)}
	r.budget = pgoutput.Budget{Bytes: cfg.Resources.Budget(), MemoryLimit: cfg.Resources.MemoryLimitBytes}
	if cfg.TransactionBudget > 0 {
		r.budget.Bytes = cfg.TransactionBudget
	}
	cfg.Log.Printf("one open transaction is held up to %d bytes; past that it is judged from its row counts", r.budget.Bytes)
	if ca := cfg.ContentAnalysis; ca != nil {
		if err := r.contentAnalysis(ca); err != nil {
			return err
		}
	}
	r.deployed = Deployed{Policy: cfg.Policy, Observe: cfg.Intervals.Observe, ContentAnalysis: r.collector != nil}
	r.settings = ApplySettings(r.deployed, nil)
	r.contentOn.Store(r.settings.ContentAnalysis)
	return r.run(ctx, secret)
}

// runtime is one agent's state: what the stream, the slot and the server
// last said, shared between the goroutines that ask.
type runtime struct {
	cfg    Config
	dialer Dialer
	client *Client
	led    *ledger.File
	log    *log.Logger

	sourceID string
	lineage  string
	name     string
	dbName   string
	budget   pgoutput.Budget

	mu sync.Mutex
	// floor is the last position the server accepted a window for. The
	// pipeline's acknowledgements are clamped to it; see ackClamp.
	floor evidence.Position
	live  *ackClamp
	// lastErr is why the stream last ended, for the heartbeat.
	lastErr        error
	lastAcceptedAt time.Time
	slot           *protocol.Slot
	gapOpen        bool
	gapKnown       bool
	gapDetail      string
	disabled       bool
	heartbeatEvery time.Duration
	baselines      baselines

	// toggle says the disabled flag changed; the stream manager re-reads it.
	toggle chan struct{}

	// deployed is what the agent was started with; settings is what is in
	// force once the server's settings are applied over it. Guarded by mu.
	// contentOn mirrors settings.ContentAnalysis for the decoding goroutine,
	// which checks it per change and should not take mu to do so. resample
	// tells the observer its interval changed.
	deployed  Deployed
	settings  Effective
	contentOn atomic.Bool
	resample  chan struct{}

	// collector and analyzer are content analysis; collector is nil when it
	// is off. lastVerdict is the answer for the window last asked about, so a
	// window the server did not accept is judged the same way when retried:
	// its sample was taken out of the collector the first time.
	collector     *content.Collector
	integrity     *content.IntegrityCollector
	lastCorrupted []rules.CorruptedColumn
	edScanVersion int
	analyzer      content.Analyzer
	lastThrough   uint64
	lastVerdict   []rules.EncryptedColumn
}

func (r *runtime) run(parent context.Context, secret []byte) error {
	ctx, fatal := context.WithCancelCause(parent)
	defer fatal(nil)

	reg, err := r.register(ctx)
	if err != nil {
		return err
	}
	r.heartbeatEvery = time.Duration(reg.HeartbeatIntervalSeconds) * time.Second
	if r.cfg.Intervals.Heartbeat > 0 {
		r.heartbeatEvery = r.cfg.Intervals.Heartbeat
	}
	if r.heartbeatEvery <= 0 {
		r.heartbeatEvery = 30 * time.Second
	}
	r.disabled = reg.Disabled
	r.applySettings(reg.Settings)
	if reg.Disabled {
		r.log.Printf("registered as %s; the server has this database turned off, so heartbeating without a stream", reg.AgentID)
	} else {
		r.log.Printf("registered as %s (lineage %s)", reg.AgentID, r.lineage)
	}

	// The floor starts where the server says the last accepted window ended.
	// Without this a restart would acknowledge nothing until its first
	// window closed, which on a quiet database is never.
	if end, found, err := r.client.LastWindowEnd(ctx, r.lineage); err != nil {
		r.log.Printf("cannot read where the last window ended: %v; acknowledging nothing until a window is accepted", err)
	} else if found {
		r.floor = end
	}

	minimizer, err := minimize.New(secret, r.sourceID)
	if err != nil {
		return err
	}

	w := &windower.Windower{
		SourceID: r.sourceID, Lineage: r.lineage,
		Ledger: r.led, Pruner: r.led, Store: r.client, Policy: r.cfg.Policy,
		Sizes: r.sizes, Baseline: r.baselines.before, Quiet: r.quiet,
		Accepted: r.raiseFloor, Log: r.log.Printf,
		// Beside the ledger, like the hash key: what judged windows removed,
		// so a size estimate PostgreSQL has not yet refreshed is not read as
		// rows that vanished (windower.carriedBefore).
		HistoryPath: r.cfg.LedgerPath + ".removals",
		LearnFor:    r.cfg.LearnFor, ProfilePath: r.cfg.LedgerPath + ".profile",
	}
	if r.collector != nil {
		w.Content = r.analyse
		w.Corruption = func() []rules.CorruptedColumn { return r.lastCorrupted }
	}

	var jobs sync.WaitGroup
	for _, job := range []func(context.Context){
		func(c context.Context) { r.streams(c, minimizer) },
		func(c context.Context) { r.judge(c, w, fatal) },
		func(c context.Context) { r.heartbeat(c, fatal) },
		func(c context.Context) { r.observe(c, fatal) },
		r.edScans,
		r.serverDatabases,
	} {
		jobs.Add(1)
		go func() {
			defer jobs.Done()
			job(ctx)
		}()
	}
	jobs.Wait()

	// Being asked to stop is not a failure, whatever the caller's context
	// gives as its cause: signal.NotifyContext names the signal there from
	// Go 1.26, and that must exit 0, not 1. Only a cause of our own, set by
	// fatal, is an error.
	if parent.Err() != nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

// register identifies the database and announces the agent, retrying until
// it works. Only two answers end it: a protocol this agent does not speak,
// and a 409, which means another server is already registered under this
// database name and carrying on would file this database's windows under it.
//
// One 409 is not the end. A major-version upgrade or a restore gives the
// server a new system identifier, and the server says so
// (CodeSystemIdentifierChanged) when this agent's key is the one the
// database's record was issued. The agent then asks once to move the record
// to the new identity, keeping its history and key (elastio/blue-stack#18080),
// and re-creates its slot if the upgrade took it.
func (r *runtime) register(ctx context.Context) (protocol.Registered, error) {
	rebind := false
	for attempt := 1; ; attempt++ {
		reg, err := r.registerOnce(ctx, rebind)
		if err == nil {
			if reg.ReboundFrom != "" {
				r.log.Printf("REBOUND -- the server moved this database's record from system identifier %s to %s "+
					"(a major-version upgrade or a restore); its history and key are kept", reg.ReboundFrom, r.sourceID)
				r.restoreSlot(ctx)
			}
			return reg, nil
		}
		var pe *ProtocolError
		if errors.As(err, &pe) {
			return reg, err
		}
		var se *StatusError
		if errors.As(err, &se) && se.Status == 409 {
			code, message := se.Refusal()
			switch {
			case code == protocol.CodeSystemIdentifierChanged && !rebind:
				r.log.Printf("this database is registered under another system identifier, and this server's is %s: "+
					"a major-version upgrade or a restore; asking the server to move its record here", r.sourceID)
				rebind = true
				continue
			case code == protocol.CodeRebindRefused:
				return reg, fmt.Errorf("the server would not move this database's record to this server: %s: %w", message, err)
			}
			return reg, fmt.Errorf("another server is registered under database %q: check that "+
				"ELASTIO_DBMON_DATABASE_URL names the server this key was issued for. If it is that server after a "+
				"major-version upgrade or a restore, the key must be the one from this database's setup and the "+
				"server must support moving the record (elastio/blue-stack#18080): %w", r.dbName, err)
		}
		if ctx.Err() != nil {
			return reg, ctx.Err()
		}
		wait := supervisor.DefaultBackoff(attempt)
		r.log.Printf("registration failed: %v; trying again in %s", err, wait)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return reg, ctx.Err()
		}
	}
}

func (r *runtime) registerOnce(ctx context.Context, rebind bool) (protocol.Registered, error) {
	id, err := r.dialer.Identify(ctx)
	if err != nil {
		return protocol.Registered{}, fmt.Errorf("identify the database: %w", err)
	}
	// The source id is the server's system identifier: stable across
	// restarts and renames, which the ledger's logical ids and every finding
	// id depend on, and it names the server rather than any one name for it.
	// The lineage joins the timeline to it with a hyphen, not a colon:
	// evidence identity joins its parts with colons and refuses one inside.
	r.sourceID = id.SystemIdentifier
	if r.cfg.ParentAgentID != "" {
		// PostgreSQL's system identifier belongs to the whole cluster. Bind
		// managed source identities to a database so findings cannot collide.
		sum := sha256.Sum256([]byte(id.Database))
		r.sourceID += "-" + hex.EncodeToString(sum[:16])
	}
	r.lineage = r.sourceID + "-" + id.Lineage
	r.dbName = id.Database
	r.name = r.cfg.AgentName
	if r.name == "" {
		if id.Host != "" {
			r.name = id.Host
		} else {
			r.name = hostOf(r.cfg.DatabaseURL)
		}
	}
	return r.client.Register(ctx, protocol.Registration{ParentAgentID: r.cfg.ParentAgentID,
		Name: r.name, AgentVersion: r.cfg.AgentVersion,
		Host: id.Host, Port: id.Port, Database: id.Database, User: id.User,
		Slot: r.cfg.Slot, Publication: r.cfg.Publication,
		ServerVersion: id.ServerVersion, SystemIdentifier: id.SystemIdentifier, Lineage: r.lineage,
		Rebind: rebind, RebindAllowHostChange: rebind && r.cfg.RebindAllowHostChange,
	})
}

// SlotRestorer is a Dialer that can put back the agent's own slot. A
// major-version upgrade cannot carry a logical slot across (the operator
// drops it to let the upgrade run), so after the server rebinds the
// database the slot the agent was deployed with is gone. It is optional, so
// a test's dialer need not be one.
type SlotRestorer interface {
	// RestoreSlot creates the configured slot with pgoutput when no slot of
	// that name exists. created says whether it did; publication says
	// whether the configured publication exists, which is never created.
	RestoreSlot(ctx context.Context) (created, publication bool, err error)
}

// restoreSlot re-creates the slot after a rebind. This is the one place the
// agent creates a slot: the operator deployed it with this slot, it went
// only because the upgrade required it, and the server has just agreed this
// is the same database. A slot that exists is left alone. A failure is not
// fatal; the slot observer reports the missing slot as a coverage gap, and
// the log says what to run.
func (r *runtime) restoreSlot(ctx context.Context) {
	if r.cfg.ScanOnly || r.cfg.Slot == "" {
		return
	}
	restorer, ok := r.dialer.(SlotRestorer)
	if !ok {
		return
	}
	created, publication, err := restorer.RestoreSlot(ctx)
	switch {
	case err != nil:
		r.log.Printf("could not re-create replication slot %q after the rebind: %v; as a user with the REPLICATION "+
			"privilege run: SELECT pg_create_logical_replication_slot('%s', 'pgoutput');", r.cfg.Slot, err, r.cfg.Slot)
	case created:
		r.log.Printf("re-created replication slot %q (pgoutput); what committed between the old slot being dropped "+
			"and now was not observed", r.cfg.Slot)
	}
	if err == nil && !publication {
		r.log.Printf("publication %q does not exist on this server; the stream cannot start until it does. "+
			"Create it as the tables' owner, for example: CREATE PUBLICATION %s FOR ALL TABLES;",
			r.cfg.Publication, r.cfg.Publication)
	}
}

// streams keeps a supervised stream running whenever the agent is enabled,
// and none when it is not. A disabled agent closes its stream and keeps
// heartbeating, so turning it back on needs no redeploy.
func (r *runtime) streams(ctx context.Context, m *minimize.Minimizer) {
	for ctx.Err() == nil {
		if r.isDisabled() {
			select {
			case <-r.toggle:
			case <-ctx.Done():
			}
			continue
		}

		sctx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- r.supervise(sctx, m) }()

	running:
		for {
			select {
			case <-r.toggle:
				if r.isDisabled() {
					r.log.Printf("the server has turned this agent off; closing the stream and heartbeating")
					stop()
					<-done
					r.setLive(nil)
					break running
				}
			case err := <-done:
				stop()
				r.setLive(nil)
				if ctx.Err() == nil {
					// With unlimited attempts the supervisor only returns when
					// the source ended by itself, which a live server never
					// does. Say so and go round again.
					r.log.Printf("the stream ended on its own: %v; reconnecting", err)
					select {
					case <-time.After(supervisor.DefaultBackoff(1)):
					case <-ctx.Done():
					}
				}
				break running
			case <-ctx.Done():
				stop()
				<-done
				r.setLive(nil)
				return
			}
		}
	}
}

// supervise runs the pipeline under the supervisor, connecting afresh per
// attempt and never giving up: a database that restarts weekly is still
// watched the week after.
func (r *runtime) supervise(ctx context.Context, m *minimize.Minimizer) error {
	sup := supervisor.New(func(c context.Context) (source.Source, error) {
		start, _, err := r.led.Accepted(c, r.sourceID, r.lineage)
		if err != nil {
			return nil, err
		}
		conn, err := r.dialer.Replicate(c, r.sourceID, r.lineage, start.Ordinal, r.settled)
		if err != nil {
			return nil, err
		}
		if b, ok := conn.(budgeted); ok {
			// Bounded as each change is decoded: a transaction too large
			// to hold is counted, rather than taking the agent past its
			// memory and into a restart that decodes it again.
			b.SetBudget(r.budget)
		}
		clamp := &ackClamp{Replication: conn, rt: r, opened: time.Now()}
		r.setLive(clamp)
		// Closed and reconnected when the server falls silent on it; see
		// silenceWatch.
		watched := &silenceWatch{Replication: clamp, opened: clamp.opened, limit: r.cfg.Intervals.reconnectAfter()}
		if t, ok := conn.(changeTransformer); ok {
			// Minimised as each change is decoded, so an open transaction
			// is never held with its row contents. Content analysis, when
			// on, samples the change first: after this it has no values.
			transform := m.Change
			if col := r.collector; col != nil {
				transform = func(c evidence.Change) evidence.Change {
					if r.contentOn.Load() {
						col.Observe(content.Rewrite(c))
						r.integrity.Observe(c)
					}
					return m.Change(c)
				}
			}
			t.TransformChanges(transform)
			return &minimizing{Replication: watched, minimizer: m, atSource: true, collector: r.collector, integrity: r.integrity, on: &r.contentOn}, nil
		}
		return &minimizing{Replication: watched, minimizer: m, collector: r.collector, integrity: r.integrity, on: &r.contentOn}, nil
	}, noting{Ledger: r.led, rt: r}, supervisor.Options{
		Observe: func(e supervisor.Event) {
			r.setLive(nil)
			if e.Err == nil || errors.Is(e.Err, context.Canceled) {
				return
			}
			r.mu.Lock()
			r.lastErr = e.Err
			r.mu.Unlock()
			r.log.Printf("the stream stopped after %s on attempt %d: %v", e.Ran.Round(time.Millisecond), e.Attempt, e.Err)
			if e.Backoff > 0 {
				r.log.Printf("  reconnecting in %s. The replication slot keeps its write-ahead log for the whole gap, on the server's disk.", e.Backoff)
			}
		},
	})
	return sup.Run(ctx)
}

// judge ticks the windower. Every error is retried on the next tick except a
// protocol the agent does not speak, which ends the run.
func (r *runtime) judge(ctx context.Context, w *windower.Windower, fatal context.CancelCauseFunc) {
	t := time.NewTicker(r.cfg.Intervals.Tick)
	defer t.Stop()
	var lastAuth time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			// The windower is this goroutine's alone, so the policy in
			// force is handed to it here, between ticks, and never changes
			// under a tick in progress.
			w.Policy = r.policy()
			err := w.Tick(ctx)
			if err == nil || ctx.Err() != nil {
				continue
			}
			var pe *ProtocolError
			var ae *AuthError
			switch {
			case errors.As(err, &pe):
				fatal(err)
				return
			case errors.As(err, &ae):
				// Said once a minute, not once a tick: the stream carries on
				// reading into the ledger and nothing is acknowledged past
				// the floor, which is the whole of what a bad token costs.
				if time.Since(lastAuth) > time.Minute {
					r.log.Printf("the server refuses this token: %v; the stream continues and windows wait", err)
					lastAuth = time.Now()
				}
			default:
				r.log.Printf("judging windows failed: %v", err)
			}
		}
	}
}

// heartbeat reports health on the server's interval and honours disabled.
func (r *runtime) heartbeat(ctx context.Context, fatal context.CancelCauseFunc) {
	for {
		r.mu.Lock()
		every := r.heartbeatEvery
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		reply, err := r.client.Heartbeat(ctx, r.heartbeatBody())
		if err != nil {
			var pe *ProtocolError
			if errors.As(err, &pe) {
				fatal(err)
				return
			}
			if ctx.Err() == nil {
				r.log.Printf("heartbeat failed: %v", err)
			}
			continue
		}
		r.mu.Lock()
		if reply.HeartbeatIntervalSeconds > 0 && r.cfg.Intervals.Heartbeat == 0 {
			r.heartbeatEvery = time.Duration(reply.HeartbeatIntervalSeconds) * time.Second
		}
		changed := r.disabled != reply.Disabled
		r.disabled = reply.Disabled
		r.mu.Unlock()
		if changed {
			select {
			case r.toggle <- struct{}{}:
			default:
			}
		}
		r.applySettings(reply.Settings)
	}
}

// applySettings puts the server's settings in force: the windower reads the
// policy at its next tick, the observer its interval at its next sample, and
// the decoder whether to sample values at its next change. Nothing restarts.
// An absent s means everything as deployed, which is also what a server older
// than this protocol sends.
func (r *runtime) applySettings(s *protocol.AgentSettings) {
	next := ApplySettings(r.deployed, s)
	r.mu.Lock()
	prev := r.settings
	r.settings = next
	r.mu.Unlock()
	r.contentOn.Store(next.ContentAnalysis)
	if r.collector != nil && prev.ContentAnalysis != next.ContentAnalysis {
		// Off drops what is held at once: values sampled while it was on
		// must not stay in memory while it is off, nor be judged if it is
		// turned back on before their window closes.
		if next.ContentAnalysis {
			r.collector.Resume()
			r.integrity.Resume()
		} else {
			r.collector.Pause()
			r.integrity.Pause()
		}
	}

	if prev.Observe != next.Observe {
		select {
		case r.resample <- struct{}{}:
		default:
		}
	}
	if !sameSettings(prev, next) {
		r.log.Printf("settings %s", next.describe())
	}
}

// sameSettings is whether two applications would read the same in the log.
func sameSettings(a, b Effective) bool {
	if a.Policy != b.Policy || a.Observe != b.Observe || a.ContentAnalysis != b.ContentAnalysis ||
		a.Applied.Revision != b.Applied.Revision || len(a.Applied.Refused) != len(b.Applied.Refused) {
		return false
	}
	for i := range a.Applied.Refused {
		if a.Applied.Refused[i] != b.Applied.Refused[i] {
			return false
		}
	}
	return true
}

// policy is the window policy in force.
func (r *runtime) policy() window.Policy {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.settings.Policy
}

// observeEvery is the sampling interval in force.
func (r *runtime) observeEvery() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.settings.Observe
}

func (r *runtime) heartbeatBody() protocol.Heartbeat {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Now().UTC()
	h := protocol.Heartbeat{EDScanVersion: r.edScanVersion, At: now, EDScans: r.cfg.OnDemandED && r.cfg.ContentAnalysis != nil}
	h.Status, h.Detail = r.status()

	r.mu.Lock()
	applied := r.settings.Applied
	h.Settings = &applied
	live := r.live
	h.Slot = r.slot
	if !r.lastAcceptedAt.IsZero() {
		at := r.lastAcceptedAt.UTC()
		h.LastAcceptedAt = &at
	}
	r.mu.Unlock()

	s := &protocol.Stream{Connected: live != nil}
	if pos, ok, err := r.led.Accepted(ctx, r.sourceID, r.lineage); err == nil && ok {
		s.Position = &pos
	}
	if live != nil {
		if c := live.Confirmed(); c != 0 {
			p := lsn(c)
			s.Confirmed = &p
		}
		heard, data := live.Liveness()
		if !heard.IsZero() {
			heard = heard.UTC()
			s.LastHeardAt = &heard
		}
		if !data.IsZero() {
			data = data.UTC()
			s.LastDataAt = &data
		}
		if clocked, ok := live.Replication.(ServerClocked); ok {
			s.LagSeconds = lagSeconds(clocked.ServerClock())
		}
	}
	h.Stream = s

	res := r.cfg.Resources
	if res.MemoryLimitBytes > 0 {
		h.MemoryLimitBytes = &res.MemoryLimitBytes
	}
	if res.PeakRSS != nil {
		if peak, ok := res.PeakRSS(); ok {
			h.MemoryPeakBytes = &peak
		}
	}
	if res.CPUMillis > 0 {
		h.TaskCPUMillis = &res.CPUMillis
	}
	return h
}

// lagSeconds is how far behind the primary the stream reads: from when the
// primary sent the latest frame to when the agent took it. Nil when nothing
// has arrived. Zero when the difference is negative, which only clock skew
// between the primary and this host can produce.
func lagSeconds(sent, received time.Time) *float64 {
	if sent.IsZero() || received.IsZero() {
		return nil
	}
	lag := received.Sub(sent).Seconds()
	if lag < 0 {
		lag = 0
	}
	return &lag
}

// status is what the heartbeat says about the stream, in one word.
func (r *runtime) status() (string, string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.disabled:
		return protocol.StatusConnecting, "turned off by the server"
	case r.gapOpen:
		return protocol.StatusDegraded, r.gapDetail
	case r.live != nil:
		heard, _ := r.live.Liveness()
		return streamStatus(r.live.opened, heard, time.Now(), r.cfg.Intervals)
	case r.lastErr != nil:
		return protocol.StatusUnreachable, r.lastErr.Error()
	}
	return protocol.StatusConnecting, ""
}

// streamStatus is what a live stream reports: streaming while the server has
// been heard from within Keepalive, degraded past it.
//
// "Never heard" is silence too, counted from when the stream opened. It used
// to read as streaming, which is how a successor whose walsender sent nothing
// after START_REPLICATION reported healthy for 2h41m while its slot was
// invalidated (orders-uat, 2026-10-01, #21). Since every status update asks
// for a reply, a healthy stream is never silent for long, so this cannot
// fire on a quiet database.
//
// now is the wall clock, and that is right here: this is liveness of a
// connection, not membership of a window, so invariant 1 does not apply.
func streamStatus(opened, heard, now time.Time, iv Intervals) (string, string) {
	quiet := silence(opened, heard, now)
	if quiet <= iv.Keepalive {
		return protocol.StatusStreaming, ""
	}
	if heard.IsZero() {
		return protocol.StatusDegraded, fmt.Sprintf("nothing heard from the server since the stream opened %s ago; reconnecting after %s",
			quiet.Round(time.Second), iv.reconnectAfter())
	}
	return protocol.StatusDegraded, fmt.Sprintf("nothing heard from the server for %s; reconnecting after %s",
		quiet.Round(time.Second), iv.reconnectAfter())
}

// silence is how long a stream has heard nothing from the server: since it
// last heard anything, or since it opened when it never has.
func silence(opened, heard, now time.Time) time.Duration {
	if heard.IsZero() {
		return now.Sub(opened)
	}
	return now.Sub(heard)
}

// errSilent ends a stream the server stopped talking on. The supervisor
// treats it like any other failure: it reconnects with its backoff, from the
// position the ledger vouches for.
type errSilent struct {
	quiet time.Duration
	heard bool
}

func (e *errSilent) Error() string {
	if !e.heard {
		return fmt.Sprintf("nothing heard from the server in the %s since the stream opened; closing it to reconnect", e.quiet.Round(time.Second))
	}
	return fmt.Sprintf("nothing heard from the server for %s; closing the stream to reconnect", e.quiet.Round(time.Second))
}

// silenceWatch closes a stream the server has stopped talking on, so the
// supervisor opens another.
//
// A connection the server holds open but sends nothing on is the one failure
// nothing else notices: the status updates satisfy wal_sender_timeout, no
// error arrives, and the slot is never advanced because no keepalive is ever
// read. On 2026-10-01 that held a slot for 2h41m until PostgreSQL invalidated
// it (#21). A fresh connection is a fresh walsender.
//
// Reconnecting changes nothing about acknowledgement. The stream ends the way
// any failed stream ends: what the ledger has accepted stays accepted,
// nothing is confirmed that was not, and the next connection resumes from the
// ledger's position, so anything the server sends again is a duplicate
// delivery the ledger already deduplicates by logical id.
//
// The wall clock is right here for the same reason it is in streamStatus.
type silenceWatch struct {
	Replication
	opened time.Time
	limit  time.Duration
}

func (w *silenceWatch) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	inner, cancel := context.WithCancelCause(ctx)
	envelopes, innerErrs := w.Replication.Envelopes(inner)
	errs := make(chan error, 1)

	go func() {
		// A quarter of the limit, so the stream ends within a quarter past it.
		tick := time.NewTicker(max(w.limit/4, 10*time.Millisecond))
		defer tick.Stop()
		for {
			select {
			case <-inner.Done():
				return
			case now := <-tick.C:
				heard, _ := w.Liveness()
				if quiet := silence(w.opened, heard, now); quiet > w.limit {
					cancel(&errSilent{quiet: quiet, heard: !heard.IsZero()})
					return
				}
			}
		}
	}()
	go func() {
		defer close(errs)
		// A cancelled source reports nothing, so the silence is the error.
		err := <-innerErrs
		var silent *errSilent
		if errors.As(context.Cause(inner), &silent) {
			err = silent
		}
		cancel(nil)
		if err != nil {
			errs <- err
		}
	}()
	return envelopes, errs
}

// observe looks at the slot on its own connection, samples sizes, and opens
// or closes a coverage gap. It runs whether or not the stream is up: a lost
// slot is exactly the case where the stream never comes up, the supervisor
// retries for ever, and without this nobody is told why.
func (r *runtime) observe(ctx context.Context, fatal context.CancelCauseFunc) {
	var mon Monitor
	defer func() {
		if mon != nil {
			closeQuietly(mon)
		}
	}()
	every := r.observeEvery()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if mon == nil {
			m, err := r.dialer.Monitor(ctx)
			if err != nil {
				if ctx.Err() == nil {
					r.log.Printf("cannot open a monitoring connection: %v", err)
				}
			} else {
				mon = m
			}
		}
		if mon != nil {
			err := r.observeOnce(ctx, mon)
			var pe *ProtocolError
			if errors.As(err, &pe) {
				fatal(err)
				return
			}
			if err != nil && ctx.Err() == nil {
				// The slot could not be looked at, or the server could not
				// be told. Neither is evidence the slot is healthy or lost,
				// so neither a gap nor a recovery is recorded.
				r.log.Printf("slot observation failed: %v", err)
				closeQuietly(mon)
				mon = nil
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-r.resample:
		}
		if next := r.observeEvery(); next != every {
			every = next
			t.Reset(every)
		}
	}
}

func (r *runtime) observeOnce(ctx context.Context, mon Monitor) error {
	obs, err := mon.Observe(ctx, r.cfg.Slot)
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.slot = &protocol.Slot{Exists: obs.Exists, Active: obs.Active, Status: obs.Status, HeldBytes: obs.HeldBytes}
	r.mu.Unlock()

	if err = r.client.Retention(ctx, protocol.Retention{
		ObservedAt: time.Now().UTC(), Observation: retention.Assess(obs, retainedBudget),
	}); err != nil {
		return err
	}
	if err = r.recordBaseline(ctx, mon); err != nil {
		return err
	}

	// The boundary is the LEDGER's last accepted position, never the
	// server's: the ledger is written before anything is acknowledged, so
	// the server's position trails what is actually held.
	boundary := ""
	if accepted, ok, err := r.led.Accepted(ctx, r.sourceID, r.lineage); err == nil && ok {
		boundary = accepted.Raw
	}
	gap, isGap := coverage.Gap(obs, coverage.Subject{
		SourceID: r.sourceID, Name: r.name, Slot: r.cfg.Slot, Lineage: r.lineage,
	}, time.Now(), boundary)

	r.mu.Lock()
	open, known := r.gapOpen, r.gapKnown
	r.mu.Unlock()
	switch {
	case isGap:
		if _, err = r.client.Gap(ctx, protocol.Gap{State: protocol.GapOpen, Finding: &gap}); err != nil {
			return err
		}
		if !open {
			r.log.Printf("COVERAGE GAP -- %s", gap.Explanation)
		}
		r.mu.Lock()
		r.gapOpen, r.gapKnown, r.gapDetail = true, true, gap.Explanation
		r.mu.Unlock()
	case open || !known:
		// A close is sent while a gap stands, and once after a start, when
		// whether one stands is not known. Every minute otherwise would be
		// a request that changes nothing.
		if _, err = r.client.Gap(ctx, protocol.Gap{State: protocol.GapClose,
			Detail: "the replication slot is readable again; what committed while it was not remains unknown"}); err != nil {
			return err
		}
		r.mu.Lock()
		r.gapOpen, r.gapKnown, r.gapDetail = false, true, ""
		r.mu.Unlock()
	}
	return nil
}

// recordBaseline samples table sizes on the observation's schedule, so that
// every window finds a sample that predates it. The time is taken BEFORE the
// query runs; recorded after, a sample that raced a transaction could claim
// to predate it.
func (r *runtime) recordBaseline(ctx context.Context, mon Monitor) error {
	at := time.Now()
	sample, err := mon.Sizes(ctx, r.cfg.Publication)
	if err != nil {
		return err
	}
	id, err := r.client.SaveSnapshot(ctx, at, sample.Rows)
	if err != nil {
		return err
	}
	r.baselines.add(at, id, sample)
	return nil
}

// sizes samples table sizes through a short-lived monitoring connection, for
// the windower's after-sample and for a window no baseline predates.
func (r *runtime) sizes(ctx context.Context) (sizes.Estimate, error) {
	mon, err := r.dialer.Monitor(ctx)
	if err != nil {
		return sizes.Estimate{}, err
	}
	defer closeQuietly(mon)
	return mon.Sizes(ctx, r.cfg.Publication)
}

// quiet reports how long the stream has been connected, hearing from the
// server, and receiving no transactions.
func (r *runtime) quiet() (time.Duration, bool) {
	r.mu.Lock()
	live := r.live
	r.mu.Unlock()
	if live == nil {
		return 0, false
	}
	lastHeard, lastData := live.Liveness()
	now := time.Now()
	if lastHeard.IsZero() || now.Sub(lastHeard) > r.cfg.Intervals.Keepalive {
		return 0, false // connected in name only
	}
	if lastData.IsZero() {
		// Nothing has arrived on this connection. Until the stream has read
		// what was written before it opened, that is a backlog, not quiet,
		// and claiming quiet would close a window a late transaction belongs
		// in. From then on it is quiet, and counted from then: less than the
		// truth, since the open window's last commit predates the connection,
		// so a window closes late and never early.
		//
		// Claiming nothing for ever was the bug. An agent restarted with a
		// window open on a quiet database never closed it, so the server
		// never accepted it, settled never held, the slot never advanced,
		// and the server invalidated it (orders-uat, 2026-10-01).
		caught := live.CaughtUp()
		if caught.IsZero() {
			return 0, true
		}
		return now.Sub(caught), true
	}
	return now.Sub(lastData), true
}

// settled is the rule an idle slot advances under: the source holds nothing
// in flight AND the ledger holds nothing the server has not accepted a window
// for. The first alone is quell-stream's rule. The second is this agent's,
// and without it a keepalive on a quiet database would release write-ahead
// log for evidence only this host holds.
func (r *runtime) settled() bool {
	r.mu.Lock()
	live, floor := r.live, r.floor
	r.mu.Unlock()
	if live == nil || !live.Settled() {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	accepted, ok, err := r.led.Accepted(ctx, r.sourceID, r.lineage)
	if err != nil {
		return false
	}
	return !ok || accepted.Ordinal <= floor.Ordinal
}

// raiseFloor is told the end of every window the server accepted. It moves
// the floor up and acknowledges again on the live stream, so the slot
// advances now rather than at the next transaction.
func (r *runtime) raiseFloor(to evidence.Position) {
	r.mu.Lock()
	if to.Ordinal > r.floor.Ordinal {
		r.floor = to
	}
	live := r.live
	r.mu.Unlock()
	if live == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := live.reack(ctx); err != nil {
		r.log.Printf("acknowledging up to %s after the server accepted it: %v", to.Raw, err)
	}
}

func (r *runtime) clamp(pos evidence.Position) evidence.Position {
	r.mu.Lock()
	defer r.mu.Unlock()
	if pos.Ordinal > r.floor.Ordinal {
		return r.floor
	}
	return pos
}

func (r *runtime) setLive(c *ackClamp) {
	r.mu.Lock()
	r.live = c
	if c != nil {
		r.lastErr = nil
	}
	r.mu.Unlock()
}

func (r *runtime) isDisabled() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.disabled
}

// ackClamp is the acknowledgement rule. The pipeline asks to acknowledge what
// the ledger holds; this passes on the lower of that and the server floor,
// and remembers what was asked so the floor rising can acknowledge again
// without waiting for the next transaction.
//
// Acknowledgements are serialised here. The pipeline and raiseFloor call from
// different goroutines, and two interleaved calls could leave the source
// believing a smaller position was confirmed after a larger one.
type ackClamp struct {
	Replication
	rt *runtime

	// opened is when the stream started, which silence is measured from
	// until the server is first heard.
	opened time.Time

	mu    sync.Mutex
	asked evidence.Position // highest position the pipeline asked for on this connection
}

func (a *ackClamp) Acknowledge(ctx context.Context, pos evidence.Position) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if pos.Ordinal > a.asked.Ordinal {
		a.asked = pos
	}
	return a.Replication.Acknowledge(ctx, a.rt.clamp(pos))
}

// reack acknowledges the highest position the pipeline has asked for, under
// the floor as it now stands. Bounded by asked because a source refuses a
// position it never emitted, and after a reconnect the floor can be ahead of
// what this connection has seen.
func (a *ackClamp) reack(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.asked.Ordinal == 0 {
		return nil
	}
	return a.Replication.Acknowledge(ctx, a.rt.clamp(a.asked))
}

// minimizing strips row contents from every transaction before the pipeline
// sees it, so nothing un-minimised can reach the ledger by any path.
//
// A source that can minimise each change as it decodes it (the live
// pgoutput source) is told to, and atSource says it was: its transactions
// arrive minimised and pass straight through. Any other source's are
// minimised here, whole, at commit. The result is the same envelope either
// way; minimize.Minimizer.Change says why.
//
// With content analysis on, it also tells the collector where each
// transaction ends: values observed before an envelope arrives belong to that
// envelope's commit.
type minimizing struct {
	Replication
	minimizer *minimize.Minimizer
	atSource  bool
	collector *content.Collector
	integrity *content.IntegrityCollector
	// on says whether content analysis is in force now; an admin can turn
	// it off while the stream runs. Nil means on whenever collector is set.
	on *atomic.Bool
}

// budgeted is a source that can bound how much of one open transaction it
// holds. *pgoutput.Source is one.
type budgeted interface {
	SetBudget(pgoutput.Budget)
}

// changeTransformer is a source that can apply a function to each change as
// it decodes it. *pgoutput.Source is one.
type changeTransformer interface {
	TransformChanges(func(evidence.Change) evidence.Change)
}

func (m *minimizing) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	if m.atSource && m.collector == nil {
		return m.Replication.Envelopes(ctx)
	}
	in, errs := m.Replication.Envelopes(ctx)
	out := make(chan evidence.Envelope)
	go func() {
		defer close(out)
		if m.collector != nil {
			// A stream that ends mid-transaction leaves values no commit
			// will claim; they must not be filed under the next one.
			defer m.collector.Discard()
			if m.integrity != nil {
				defer m.integrity.Discard()
			}
		}
		for e := range in {
			if m.collector != nil {
				if !m.atSource && (m.on == nil || m.on.Load()) {
					for _, c := range e.Changes {
						m.collector.Observe(content.Rewrite(c))
						if m.integrity != nil {
							m.integrity.Observe(c)
						}
					}
				}
				m.collector.Commit(e.Commit.Ordinal)
				if m.integrity != nil {
					m.integrity.Commit(e.Commit.Ordinal)
				}
			}
			if !m.atSource {
				e = m.minimizer.Envelope(e)
			}
			select {
			case out <- e:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, errs
}

// contentAnalysis prepares the collector and the analyser, and says so.
func (r *runtime) contentAnalysis(ca *ContentAnalysis) error {
	if ca.ScratchDir == "" {
		return errors.New("content analysis needs a scratch directory the encryption detector shares")
	}
	if err := os.MkdirAll(ca.ScratchDir, 0o700); err != nil {
		return fmt.Errorf("content analysis scratch directory: %w", err)
	}
	det := ca.Detector
	if det == nil {
		c, err := ed.New(ca.Addr)
		if err != nil {
			return err
		}
		det = c
	}
	perColumn, total := ca.ColumnBytes, ca.TotalBytes
	if perColumn <= 0 {
		perColumn = content.DefaultColumnBytes
	}
	if total <= 0 {
		total = content.DefaultTotalBytes
	}
	r.collector = content.NewCollector(perColumn, total)
	r.integrity = &content.IntegrityCollector{}
	r.analyzer = content.Analyzer{
		Detector: det, Dir: ca.ScratchDir,
		MinBytes: content.DefaultMinBytes, MaxBytes: content.DefaultMaxBytes,
		Timeout: content.DefaultTimeout,
	}
	r.edScanVersion = 1
	if ca.Detector == nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		verdict, err := r.analyzer.AnalyzeCorruptionValue(ctx, `\x`+hex.EncodeToString(scanfixture.CorruptedGzip()), true)
		cancel()
		if err == nil && verdict == "detected" {
			r.edScanVersion = 2
		} else {
			r.log.Printf("native corruption detection is unavailable; encryption scans remain available")
		}
	}
	r.log.Printf("content analysis is on: rewritten values are sampled in memory (at most %d bytes) and the encryption detector at %s is asked about them when a window closes; they are never stored", total, ca.Addr)
	return nil
}

// analyse is the windower's Content: what the encryption detector says about
// the values a closing window rewrote. It raises and never silences, so a
// detector that cannot be reached costs the window its verdict and nothing
// else -- and says so.
func (r *runtime) analyse(ctx context.Context, closing []evidence.Envelope, through evidence.Position) []rules.EncryptedColumn {
	if !r.contentOn.Load() {
		// Turned off: the window is judged as an agent deployed without it
		// would judge it, including a window retried after the server
		// refused it while content analysis was still on. Its old verdict is
		// not reused, and the collector, paused, holds nothing to ask about.
		r.lastThrough, r.lastVerdict, r.lastCorrupted = 0, nil, nil
		return nil
	}
	if through.Ordinal == r.lastThrough && r.lastThrough != 0 {
		return r.lastVerdict
	}
	values, thinned, spans := r.collector.TakeWithCommits(through.Ordinal)
	if r.integrity != nil {
		var err error
		r.lastCorrupted, err = r.analyzer.AnalyzeIntegrity(ctx, r.integrity.Take(through.Ordinal))
		if err != nil {
			r.log.Printf("replicated corruption analysis: %v", err)
		}
	}
	var enc []rules.EncryptedColumn
	if len(values) > 0 {
		v, err := r.analyzer.Analyze(ctx, values, thinned, content.Rewritten(closing))
		switch {
		case err != nil:
			r.log.Printf("content analysis: %v; the window ending at %s is judged without it", err, through.Raw)
		case v.Asked > 0:
			r.log.Printf("content analysis: the encryption detector judged %d column(s) of the window ending at %s: %s",
				v.Asked, through.Raw, describeAnswers(v.Answers))
		}
		enc = content.PlaceCommits(v.Encrypted, spans, closing)
	}
	r.lastThrough, r.lastVerdict = through.Ordinal, enc
	return enc
}

// describeAnswers names each column and its verdict, never a value.
func describeAnswers(answers map[string]string) string {
	cols := make([]string, 0, len(answers))
	for c := range answers {
		cols = append(cols, c)
	}
	sort.Strings(cols)
	parts := make([]string, 0, len(cols))
	for _, c := range cols {
		parts = append(parts, c+" "+answers[c])
	}
	return strings.Join(parts, ", ")
}

// noting records when evidence last became durable, for the heartbeat.
type noting struct {
	ledger.Ledger
	rt *runtime
}

func (n noting) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	fresh, err := n.Ledger.Accept(ctx, e)
	if err == nil && fresh {
		n.rt.mu.Lock()
		n.rt.lastAcceptedAt = time.Now()
		n.rt.mu.Unlock()
	}
	return fresh, err
}

// baselinesKept is how many periodic size samples are held. A window needs
// the newest one older than itself, and windows are at most MaxSpan long, so
// a handful spanning a little more than that is enough.
const baselinesKept = 32

// baselines is a short history of periodic size samples.
type baselines struct {
	mu      sync.Mutex
	samples []baselineSample
}

type baselineSample struct {
	at     time.Time
	id     string
	sample sizes.Estimate
}

func (b *baselines) add(at time.Time, id string, sample sizes.Estimate) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.samples = append(b.samples, baselineSample{at: at, id: id, sample: sample})
	if len(b.samples) > baselinesKept {
		b.samples = b.samples[len(b.samples)-baselinesKept:]
	}
}

func (b *baselines) before(t time.Time) (sizes.Estimate, string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := len(b.samples) - 1; i >= 0; i-- {
		if b.samples[i].at.Before(t) {
			return b.samples[i].sample, b.samples[i].id, true
		}
	}
	return sizes.Estimate{}, "", false
}

func closeQuietly(m Monitor) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = m.Close(ctx)
}

// hashSecret is the minimiser's key: the one given, or one generated on the
// first start and kept beside the ledger.
//
// It MUST be stable for the life of the ledger, and not only within a
// process. Review compares keys between a finding's window and what followed,
// which may straddle a restart. Worse, a restart resumes from the slot's own
// position, which sits at the server floor and behind the ledger, so the
// transactions between are redelivered; minimised under a fresh key they
// have the same logical id and different bytes, which the ledger rightly
// refuses as conflicting evidence, and the pipeline would stop on the first
// one, every restart. So a generated key is written next to the ledger, mode
// 0600, and read back on the next start.
func hashSecret(given []byte, ledgerPath string, log *log.Logger) ([]byte, error) {
	if len(given) > 0 {
		return given, nil
	}
	path := ledgerPath + ".key"
	if b, err := os.ReadFile(path); err == nil && len(b) >= 32 {
		return b, nil
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return nil, fmt.Errorf("generating a hashing key: %w", err)
	}
	key := []byte(hex.EncodeToString(raw))
	if err := os.WriteFile(path, key, 0o600); err != nil {
		return nil, fmt.Errorf("keeping the hashing key beside the ledger: %w", err)
	}
	log.Printf("no ELASTIO_DBMON_HASH_SECRET; generated one at %s. Keep it with the ledger: evidence hashed under a different key cannot be compared with what the ledger holds", path)
	return key, nil
}
