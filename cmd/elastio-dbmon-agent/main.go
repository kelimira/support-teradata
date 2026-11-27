// Command elastio-dbmon-agent watches one PostgreSQL database for ever and reports
// judged windows to a server.
//
// THIS IS THE CUSTOMER-SIDE PROCESS. quell-stream is the connector for one
// capture: it reads until the stream goes quiet, writes a ledger, and exits,
// and quell judges the ledger afterwards. This runs both, together, without
// ending: it reads the replication stream into a local ledger, cuts the
// ledger into windows on commit time, judges each window where it stands,
// and pushes ONLY the judged window, its findings, coverage gaps and slot
// observations to a server over HTTPS with a bearer token. No row content
// and no keys leave the host; the ledger itself holds only minimised
// evidence. The wire contract is api/agent/openapi.yaml and it is fixed.
//
// # What it is not
//
// It is not a second copy of the detectors: the rules, features and window
// policy are the same packages quell and the corpus gate use. It is not a
// platform component: it knows a base URL and a token, and any product that
// answers the contract is a server it can report to. It has no AWS code.
//
// # The acknowledgement rule
//
// quell-stream acknowledges the slot once its own ledger is durable. This
// acknowledges only up to positions the SERVER has accepted a window for.
// The ledger here is a working file on a customer host; the record is the
// server's, and write-ahead log is released only for evidence the record
// holds a verdict on. On a quiet database the slot still advances: a
// keepalive is confirmed when nothing is in flight and nothing in the ledger
// is unaccepted, so an idle server does not retain log on the agent's
// account.
//
// # It never creates or drops a slot, with one exception
//
// A slot is what holds write-ahead log on the server, so creating one is an
// operational act with a disk-space consequence and dropping one destroys the
// client's place in the stream. Both belong to whoever runs the database.
//
// The exception is a rebind. A major-version upgrade cannot carry a logical
// slot across, so the operator drops it, and the server comes back with a
// new system identifier. When the server agrees it is the same database and
// moves its record (docs/MAJOR-UPGRADE.md), the agent re-creates the slot it
// was deployed with, under the same name, if no slot of that name exists.
//
// # Configuration
//
// Everything comes from the environment, so a container needs no file:
//
//	ELASTIO_DBMON_SERVER_URL    base URL the contract's paths are appended to (required)
//	ELASTIO_DBMON_API_KEY       bearer token (required; never logged)
//	ELASTIO_DBMON_DATABASE_URL  postgres:// URL (required); replication=database
//	                            is added for the stream, sslmode=verify-full
//	                            when unset
//	ELASTIO_DBMON_SLOT          an existing pgoutput slot (required unless SCAN_ONLY)
//	ELASTIO_DBMON_PUBLICATION   publication (required unless SCAN_ONLY)
//	ELASTIO_DBMON_AGENT_NAME    what the UI shows; default: the database host
//	ELASTIO_DBMON_LEDGER_PATH   default /var/lib/elastio-dbmon/ledger
//	ELASTIO_DBMON_HASH_SECRET   key for minimising evidence, at least 32 bytes;
//	                            when unset one is generated and kept beside the
//	                            ledger
//	ELASTIO_DBMON_REBIND_ALLOW_HOST_CHANGE  true lets the server move this
//	                            database's record although its host or port
//	                            changed (a restore to a new endpoint); see
//	                            docs/MAJOR-UPGRADE.md. Default: false
//	ELASTIO_DBMON_ON_DEMAND_ED  true enables separate paced SQL reads (requires ED_ADDR)
//	ELASTIO_DBMON_SCAN_ONLY     true uses CONNECT/SELECT without replication or ledger
//	ELASTIO_DBMON_DATABASE_URL  teradata://user:pass@host[:1025]/[db]?sslmode=require selects Teradata:
//	                            on-demand scan only (needs SCAN_ONLY and ON_DEMAND_ED)
//	ELASTIO_DBMON_TERADATA_INCLUDE_SYSTEM  true lists Teradata system databases in discovery
//	ELASTIO_DBMON_LOG_FORMAT    json (default) or text
//	ELASTIO_DBMON_ED_ADDR       Elastio's encryption detector, host:port; when
//	                            set, content analysis is on (default: off)
//	ELASTIO_DBMON_ED_SCRATCH_DIR  where a window's sample is written for the
//	                            detector to read, at the same path in both
//	                            containers; default /var/lib/elastio-dbmon-ed.
//	                            Task-local storage, never the ledger's
//
// Every variable before ELASTIO_DBMON_LOG_FORMAT is also read under its old
// name, QUELL_ in place of ELASTIO_DBMON_, so an agent deployed before 0.1.5
// keeps working when only its image changes. The new name wins when both are
// set.
//
// GOMEMLIMIT, when set, is honoured as the Go runtime documents. When it is
// not, the agent sets a soft memory limit of 80% of its memory limit, so the
// collector works harder near the limit instead of letting garbage take the
// task past it. The limit is the container's cgroup's, else the nearest
// cgroup above it, else the ECS task metadata's (a Fargate task's limit is
// on the task, where the container's own cgroup reads "max"); internal/limits
// says why each. GOMAXPROCS, when not set, follows the metadata's CPU where
// the Go runtime could not see a quota. The first log line says which source
// each came from.
//
// One open transaction may hold 30% of the Go memory limit before it is
// counted rather than held (internal/sizing), and with no limit found at all
// the budget is that of the smallest task, 512 MiB.
//
// Logs are one JSON object per line on stderr, so CloudWatch Logs Insights
// discovers msg, level, agent and version as fields without a parse step.
//
// Exit status: 0 on SIGINT or SIGTERM, 2 for configuration that cannot be
// used, 1 for a failure the agent cannot retry (a protocol it does not speak,
// a database name another server already owns, a ledger it cannot open).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/agent"
	"github.com/elastio/database-monitoring-agent/internal/edscan/teradata"
	"github.com/elastio/database-monitoring-agent/internal/limits"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
)

// name is what the logs call this process.
const name = "elastio-dbmon-agent"

// version is what the X-Quell-Agent header carries. Set at build time with
// -ldflags "-X main.version=...".
var version = "dev"

// edScratchDir is where content analysis writes a window's sample for the
// encryption detector. The image creates it, owned by the agent's user, so a
// task-local volume mounted there is writable.
const edScratchDir = "/var/lib/elastio-dbmon-ed"

// maxLearnDays bounds ELASTIO_DBMON_LEARN_DAYS well inside time.Duration, so a
// large value cannot overflow into a negative period that turns learning off.
const maxLearnDays = 3650

// Where the ledger lives when nothing says. legacyLedgerDir is where agents
// before 0.1.5 kept it; see defaultLedgerPath.
const (
	ledgerDir       = "/var/lib/elastio-dbmon"
	legacyLedgerDir = "/var/lib/quell"
)

func main() {
	os.Exit(run())
}

func run() int {
	get := os.Getenv
	logger := newLogger(os.Stderr, get)

	env := &environment{get: get}
	cfg, err := configFromEnv(env, statPath)
	if err != nil {
		logger.Error(err.Error())
		return 2
	}
	found := detectLimits(get)
	soft, softFrom := applyMemoryLimit(get, found)
	procs, procsFrom := applyCPULimit(get, found)
	logger.Info("starting",
		"gomaxprocs", procs, "gomaxprocs_from", procsFrom, "num_cpu", runtime.NumCPU(),
		"task_cpu_millis", found.CPUMillis, "task_cpu_from", found.CPUFrom,
		"memory_limit_bytes", found.MemoryBytes, "memory_limit_from", found.MemoryFrom,
		"go_memory_limit_bytes", soft, "go_memory_limit_from", softFrom,
		"ledger", cfg.LedgerPath)
	if legacy := env.legacyUsed(); len(legacy) > 0 {
		logger.Warn("configured by the old QUELL_* variable names; rename them to ELASTIO_DBMON_*, which win when both are set",
			"legacy", strings.Join(legacy, ","))
	}

	cfg.Log = slog.NewLogLogger(logger.Handler(), slog.LevelInfo)
	cfg.Resources = agent.Resources{MemoryLimitBytes: found.MemoryBytes, CPUMillis: found.CPUMillis, PeakRSS: peakRSS}
	if softFrom != limits.FromNone {
		cfg.Resources.GoMemoryLimitBytes = soft
	}
	cfg.AgentVersion = version

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := agent.Run(ctx, cfg); err != nil {
		logger.Error(err.Error())
		return 1
	}
	logger.Info("stopped")
	return 0
}

// newLogger writes one JSON object per line, or logfmt when
// ELASTIO_DBMON_LOG_FORMAT is text. Every line carries the agent's name and
// version, so a log group holding several agents can be filtered by either.
func newLogger(w io.Writer, get func(string) string) *slog.Logger {
	var h slog.Handler
	if strings.EqualFold(get("ELASTIO_DBMON_LOG_FORMAT"), "text") {
		h = slog.NewTextHandler(w, nil)
	} else {
		h = slog.NewJSONHandler(w, nil)
	}
	return slog.New(h).With("agent", name, "version", version)
}

// environment reads a variable under its name and, failing that, under the
// name it had before 0.1.5, remembering which old names it had to use.
type environment struct {
	get    func(string) string
	legacy []string
}

const (
	prefix       = "ELASTIO_DBMON_"
	legacyPrefix = "QUELL_"
)

func (e *environment) lookup(suffix string) string {
	if v := e.get(prefix + suffix); v != "" {
		return v
	}
	v := e.get(legacyPrefix + suffix)
	if v != "" {
		e.legacy = append(e.legacy, legacyPrefix+suffix)
	}
	return v
}

func (e *environment) legacyUsed() []string { return e.legacy }

// configFromEnv reads the environment. It is a function of a lookup so the
// refusals can be tested without touching the process environment.
func configFromEnv(env *environment, exists func(string) bool) (agent.Config, error) {
	cfg := agent.Config{
		ServerURL:   env.lookup("SERVER_URL"),
		APIKey:      env.lookup("API_KEY"),
		DatabaseURL: env.lookup("DATABASE_URL"),
		Slot:        env.lookup("SLOT"),
		Publication: env.lookup("PUBLICATION"),
		AgentName:   env.lookup("AGENT_NAME"),
		OnDemandED:  env.lookup("ON_DEMAND_ED") == "true",
		ScanOnly:    env.lookup("SCAN_ONLY") == "true",

		TeradataIncludeSystem: env.lookup("TERADATA_INCLUDE_SYSTEM") == "true",
		LedgerPath:            env.lookup("LEDGER_PATH"),

		RebindAllowHostChange: env.lookup("REBIND_ALLOW_HOST_CHANGE") == "true",
	}
	if cfg.LedgerPath == "" {
		cfg.LedgerPath = defaultLedgerPath(exists)
	}
	// The deletion detector learns this database's own turnover for LEARN_DAYS
	// before judging with it; 0 turns learning off. See rules.Profile.
	cfg.LearnFor = rules.DefaultLearnFor
	if s := env.lookup("LEARN_DAYS"); s != "" {
		days, err := strconv.Atoi(s)
		if err != nil || days < 0 || days > maxLearnDays {
			return cfg, fmt.Errorf("%sLEARN_DAYS must be a whole number of days from 0 (learning off) to %d; got %q", prefix, maxLearnDays, s)
		}
		cfg.LearnFor = time.Duration(days) * 24 * time.Hour
	}
	if s := env.lookup("HASH_SECRET"); s != "" {
		if len(s) < 32 {
			return cfg, errors.New(prefix + "HASH_SECRET must be at least 32 bytes; a short one makes hashed keys recoverable by enumeration")
		}
		cfg.HashSecret = []byte(s)
	}
	// CONTENT ANALYSIS IS OPTED INTO. It is the one part of the agent that
	// holds row contents, in memory and briefly, so naming the detector is
	// what turns it on.
	if addr := env.lookup("ED_ADDR"); addr != "" {
		dir := env.lookup("ED_SCRATCH_DIR")
		if dir == "" {
			dir = edScratchDir
		}
		if dir == filepath.Dir(cfg.LedgerPath) || strings.HasPrefix(dir, filepath.Dir(cfg.LedgerPath)+"/") {
			return cfg, errors.New(prefix + "ED_SCRATCH_DIR must not be inside the ledger's directory: that is durable storage, and a window's values must never be kept")
		}
		cfg.ContentAnalysis = &agent.ContentAnalysis{Addr: addr, ScratchDir: dir}
	}
	if strings.HasPrefix(strings.ToLower(cfg.DatabaseURL), "teradata:") {
		// Phase 1: Teradata has the on-demand scan only; there is no live monitoring yet.
		if !cfg.ScanOnly {
			return cfg, errors.New("Teradata live monitoring is not available; set " + prefix + "SCAN_ONLY=true")
		}
		if !cfg.OnDemandED {
			return cfg, errors.New("Teradata requires " + prefix + "ON_DEMAND_ED=true")
		}
		if _, err := teradata.ParseURL(cfg.DatabaseURL); err != nil {
			return cfg, errors.New(prefix + "DATABASE_URL: " + err.Error())
		}
	}
	var missing []string
	for _, v := range []struct{ name, value string }{
		{"SERVER_URL", cfg.ServerURL},
		{"API_KEY", cfg.APIKey},
		{"DATABASE_URL", cfg.DatabaseURL},
		{"SLOT", cfg.Slot},
		{"PUBLICATION", cfg.Publication},
	} {
		if cfg.ScanOnly && (v.name == "SLOT" || v.name == "PUBLICATION") {
			continue
		}
		if v.value == "" {
			missing = append(missing, prefix+v.name)
		}
	}
	if len(missing) > 0 {
		return cfg, fmt.Errorf("not set: %s", strings.Join(missing, ", "))
	}
	return cfg, nil
}

// defaultLedgerPath is /var/lib/elastio-dbmon/ledger, unless this is an agent
// from before 0.1.5 whose storage is mounted at the old place. Losing the
// ledger costs a redelivery, and losing the generated hash key beside it
// costs every finding under review its explanation, so an upgrade that
// changes only the image must keep finding both. The image no longer creates
// /var/lib/quell, so a directory there is a mount somebody configured.
func defaultLedgerPath(exists func(string) bool) string {
	switch {
	case exists(ledgerDir + "/ledger"):
		return ledgerDir + "/ledger"
	case exists(legacyLedgerDir):
		return legacyLedgerDir + "/ledger"
	}
	return ledgerDir + "/ledger"
}

func statPath(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func readFile(path string) ([]byte, error) { return os.ReadFile(path) }

func peakRSS() (int64, bool) { return limits.PeakRSS(readFile) }

// applyMemoryLimit sets the runtime's soft memory limit when GOMEMLIMIT does
// not already set one, to sizing.GoLimitPercent of the memory limit found,
// and reports the soft limit in force and where it came from.
//
// Go does not do this by itself, as it does GOMAXPROCS from the CPU quota
// since 1.25. Without it the collector paces on GOGC alone, and a heap whose
// live size is half the container's memory is allowed to double before it is
// collected: that is the arithmetic of an out-of-memory kill on a large
// transaction, not a leak.
func applyMemoryLimit(get func(string) string, found limits.Limits) (int64, string) {
	if get("GOMEMLIMIT") != "" {
		return debug.SetMemoryLimit(-1), "GOMEMLIMIT"
	}
	if found.MemoryBytes <= 0 {
		return debug.SetMemoryLimit(-1), limits.FromNone
	}
	soft := sizing.GoLimit(found.MemoryBytes)
	debug.SetMemoryLimit(soft)
	return soft, found.MemoryFrom
}

// applyCPULimit sets GOMAXPROCS from a CPU limit the Go runtime cannot see,
// and reports what it is and why.
//
// Go reads the CPU quota from the cgroup, its own and the ones above it as
// far as they are visible, so a limit found there is one Go has already
// applied, rounded up to at least two, and it is left alone. A Fargate
// task's quota is on the task, outside the container's view, so Go sees none
// and runs one P per CPU of the host: two at 0.25 vCPU, which is what the
// UAT log shows. A limit found only in the task metadata is applied here,
// as whole CPUs rounded up, at least one.
func applyCPULimit(get func(string) string, found limits.Limits) (int, string) {
	switch {
	case get("GOMAXPROCS") != "":
		return runtime.GOMAXPROCS(0), "GOMAXPROCS"
	case found.CPUFrom == limits.FromECSMetadata:
		n := limits.Procs(found.CPUMillis)
		if n < runtime.GOMAXPROCS(0) {
			runtime.GOMAXPROCS(n)
		}
		return runtime.GOMAXPROCS(0), found.CPUFrom
	case found.CPUFrom != limits.FromNone:
		return runtime.GOMAXPROCS(0), "go-runtime"
	}
	return runtime.GOMAXPROCS(0), limits.FromNone
}

// detectLimits looks for the limits with a deadline: the metadata endpoint
// is a network call, and a start that hangs on it would be worse than one
// that does without it.
func detectLimits(get func(string) string) limits.Limits {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return limits.Detect(ctx, limits.Env{Getenv: get, ReadFile: readFile})
}
