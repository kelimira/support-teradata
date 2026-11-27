package main

import (
	"bytes"
	"encoding/json"
	"math"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/limits"
)

func env(m map[string]string) *environment {
	return &environment{get: func(k string) string { return m[k] }}
}

func nothingExists(string) bool { return false }

var complete = map[string]string{
	"ELASTIO_DBMON_SERVER_URL":   "https://tenant.example.com/agent",
	"ELASTIO_DBMON_API_KEY":      "t",
	"ELASTIO_DBMON_DATABASE_URL": "postgres://agent@db/app",
	"ELASTIO_DBMON_SLOT":         "dbmon",
	"ELASTIO_DBMON_PUBLICATION":  "dbmon",
}

func with(base map[string]string, kv ...string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for i := 0; i+1 < len(kv); i += 2 {
		out[kv[i]] = kv[i+1]
	}
	return out
}

func TestEveryRequiredVariableIsNamedWhenMissing(t *testing.T) {
	_, err := configFromEnv(env(map[string]string{}), nothingExists)
	if err == nil {
		t.Fatal("an empty environment was accepted")
	}
	for _, name := range []string{"ELASTIO_DBMON_SERVER_URL", "ELASTIO_DBMON_API_KEY", "ELASTIO_DBMON_DATABASE_URL", "ELASTIO_DBMON_SLOT", "ELASTIO_DBMON_PUBLICATION"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("the refusal does not name %s: %v", name, err)
		}
	}
	if strings.Contains(err.Error(), "QUELL_") {
		t.Errorf("the refusal names the old variables: %v", err)
	}
}

func TestDefaultsAndTheSecretLength(t *testing.T) {
	cfg, err := configFromEnv(env(complete), nothingExists)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LedgerPath != "/var/lib/elastio-dbmon/ledger" {
		t.Errorf("ledger path defaults to %q", cfg.LedgerPath)
	}
	if cfg.HashSecret != nil {
		t.Error("a secret appeared from nowhere")
	}

	_, err = configFromEnv(env(with(complete, "ELASTIO_DBMON_HASH_SECRET", "too short")), nothingExists)
	if err == nil || !strings.Contains(err.Error(), "ELASTIO_DBMON_HASH_SECRET") {
		t.Fatalf("a short hashing secret was not refused by its name: %v", err)
	}
}

// An agent deployed before 0.1.5 is configured by QUELL_* names. Changing
// only its image must not stop it.
func TestTheOldNamesStillConfigureTheAgent(t *testing.T) {
	old := map[string]string{
		"QUELL_SERVER_URL":   "https://tenant.example.com/agent",
		"QUELL_API_KEY":      "t",
		"QUELL_DATABASE_URL": "postgres://agent@db/app",
		"QUELL_SLOT":         "quell",
		"QUELL_PUBLICATION":  "quell",
		"QUELL_AGENT_NAME":   "orders",
		"QUELL_LEDGER_PATH":  "/data/ledger",
		"QUELL_HASH_SECRET":  strings.Repeat("k", 32),
	}
	e := env(old)
	cfg, err := configFromEnv(e, nothingExists)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ServerURL != old["QUELL_SERVER_URL"] || cfg.Slot != "quell" || cfg.AgentName != "orders" ||
		cfg.LedgerPath != "/data/ledger" || string(cfg.HashSecret) != old["QUELL_HASH_SECRET"] {
		t.Errorf("the old names were not all read: %+v", cfg)
	}
	if got := len(e.legacyUsed()); got != len(old) {
		t.Errorf("%d old names reported as used, want %d: %v", got, len(old), e.legacyUsed())
	}

	_, err = configFromEnv(env(with(old, "QUELL_HASH_SECRET", "short")), nothingExists)
	if err == nil || !strings.Contains(err.Error(), "ELASTIO_DBMON_HASH_SECRET") {
		t.Errorf("a short secret under the old name is refused under the new one: %v", err)
	}
}

func TestTheNewNameWinsWhenBothAreSet(t *testing.T) {
	e := env(with(complete, "QUELL_SLOT", "old-slot", "QUELL_SERVER_URL", "https://old.example.com"))
	cfg, err := configFromEnv(e, nothingExists)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Slot != "dbmon" || cfg.ServerURL != complete["ELASTIO_DBMON_SERVER_URL"] {
		t.Errorf("an old name overrode a new one: %+v", cfg)
	}
	if len(e.legacyUsed()) != 0 {
		t.Errorf("old names reported as used when the new ones answered: %v", e.legacyUsed())
	}
}

// Storage mounted at the old place, by a runtime configured before 0.1.5,
// keeps being used: the ledger and the hash key beside it are there.
func TestTheDefaultLedgerFollowsStorageMountedAtTheOldPlace(t *testing.T) {
	for _, c := range []struct {
		exist []string
		want  string
	}{
		{nil, "/var/lib/elastio-dbmon/ledger"},
		{[]string{"/var/lib/elastio-dbmon"}, "/var/lib/elastio-dbmon/ledger"},
		{[]string{"/var/lib/elastio-dbmon", "/var/lib/quell"}, "/var/lib/quell/ledger"},
		{[]string{"/var/lib/elastio-dbmon", "/var/lib/elastio-dbmon/ledger", "/var/lib/quell"}, "/var/lib/elastio-dbmon/ledger"},
	} {
		exists := func(p string) bool {
			for _, e := range c.exist {
				if e == p {
					return true
				}
			}
			return false
		}
		if got := defaultLedgerPath(exists); got != c.want {
			t.Errorf("with %v present the ledger defaults to %s, want %s", c.exist, got, c.want)
		}
	}
}

// The limits found are applied, and the source of each is what the first
// log line reports. Where each is found is internal/limits' test; this is
// what the command does with it.
func TestTheLimitsFoundAreApplied(t *testing.T) {
	prevMem := debug.SetMemoryLimit(-1)
	prevProcs := runtime.GOMAXPROCS(0)
	t.Cleanup(func() {
		debug.SetMemoryLimit(prevMem)
		runtime.GOMAXPROCS(prevProcs)
	})
	unset := func(string) string { return "" }

	soft, from := applyMemoryLimit(unset, limits.Limits{MemoryBytes: 512 << 20, MemoryFrom: limits.FromECSMetadata})
	if want := int64(512<<20) / 100 * 80; soft != want || from != limits.FromECSMetadata || debug.SetMemoryLimit(-1) != want {
		t.Errorf("a 512 MiB task from the metadata set %d from %q, want %d from %q", soft, from, want, limits.FromECSMetadata)
	}
	if _, from := applyMemoryLimit(func(k string) string {
		if k == "GOMEMLIMIT" {
			return "300MiB"
		}
		return ""
	}, limits.Limits{MemoryBytes: 512 << 20, MemoryFrom: limits.FromCgroup}); from != "GOMEMLIMIT" {
		t.Errorf("an explicit GOMEMLIMIT reported as from %q", from)
	}
	debug.SetMemoryLimit(math.MaxInt64)
	if soft, from := applyMemoryLimit(unset, limits.Limits{MemoryFrom: limits.FromNone}); from != limits.FromNone || soft != math.MaxInt64 {
		t.Errorf("with no limit found the soft limit is %d from %q; nothing may be set", soft, from)
	}

	runtime.GOMAXPROCS(4)
	if n, from := applyCPULimit(unset, limits.Limits{CPUMillis: 250, CPUFrom: limits.FromECSMetadata}); n != 1 || from != limits.FromECSMetadata {
		t.Errorf("0.25 vCPU from the metadata gave GOMAXPROCS %d from %q, want 1", n, from)
	}
	runtime.GOMAXPROCS(4)
	if n, from := applyCPULimit(unset, limits.Limits{CPUMillis: 250, CPUFrom: limits.FromParentCgroup}); n != 4 || from != "go-runtime" {
		t.Errorf("a quota in a visible cgroup is the Go runtime's to apply; got %d from %q", n, from)
	}
	if n, from := applyCPULimit(func(k string) string {
		if k == "GOMAXPROCS" {
			return "4"
		}
		return ""
	}, limits.Limits{CPUMillis: 250, CPUFrom: limits.FromECSMetadata}); n != 4 || from != "GOMAXPROCS" {
		t.Errorf("an explicit GOMAXPROCS was overridden: %d from %q", n, from)
	}
}

func TestLogLinesAreJSONAndNameTheAgent(t *testing.T) {
	var buf bytes.Buffer
	l := newLogger(&buf, func(string) string { return "" })
	l.Info("registered as a-1")
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("not one JSON object: %q: %v", buf.String(), err)
	}
	if line["agent"] != "elastio-dbmon-agent" || line["msg"] != "registered as a-1" || line["level"] != "INFO" {
		t.Errorf("unexpected line %v", line)
	}
	if strings.Contains(strings.ToLower(buf.String()), "quell") {
		t.Errorf("a log line says quell: %s", buf.String())
	}

	buf.Reset()
	l = newLogger(&buf, func(k string) string {
		if k == "ELASTIO_DBMON_LOG_FORMAT" {
			return "text"
		}
		return ""
	})
	l.Info("hello")
	if !strings.Contains(buf.String(), "agent=elastio-dbmon-agent") || !strings.Contains(buf.String(), "msg=hello") {
		t.Errorf("text format: %q", buf.String())
	}
}

// Content analysis is off unless the detector is named, and naming it is all
// it takes: the scratch directory has a default the image creates.
func TestContentAnalysisIsOptedInto(t *testing.T) {
	cfg, err := configFromEnv(env(complete), nothingExists)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ContentAnalysis != nil {
		t.Fatalf("content analysis is on with no detector named: %+v", cfg.ContentAnalysis)
	}
	cfg, err = configFromEnv(env(with(complete, "ELASTIO_DBMON_ED_ADDR", "127.0.0.1:50051")), nothingExists)
	if err != nil {
		t.Fatal(err)
	}
	ca := cfg.ContentAnalysis
	if ca == nil || ca.Addr != "127.0.0.1:50051" || ca.ScratchDir != "/var/lib/elastio-dbmon-ed" {
		t.Fatalf("got %+v", ca)
	}
	cfg, _ = configFromEnv(env(with(complete, "ELASTIO_DBMON_ED_ADDR", "ed:80", "ELASTIO_DBMON_ED_SCRATCH_DIR", "/scratch")), nothingExists)
	if cfg.ContentAnalysis.ScratchDir != "/scratch" {
		t.Errorf("scratch directory %q", cfg.ContentAnalysis.ScratchDir)
	}
}

// A window's values are never kept, so the scratch directory must not be the
// ledger's durable storage -- refused, not warned about.
func TestTheScratchDirectoryIsNeverTheLedgers(t *testing.T) {
	for _, dir := range []string{"/var/lib/elastio-dbmon", "/var/lib/elastio-dbmon/ed"} {
		_, err := configFromEnv(env(with(complete, "ELASTIO_DBMON_ED_ADDR", "ed:80", "ELASTIO_DBMON_ED_SCRATCH_DIR", dir)), nothingExists)
		if err == nil || !strings.Contains(err.Error(), "ED_SCRATCH_DIR") {
			t.Errorf("%s was accepted as scratch space: %v", dir, err)
		}
	}
}

func TestTheLearningPeriodDefaultsToTwoWeeksAndCanBeTurnedOff(t *testing.T) {
	cfg, err := configFromEnv(env(complete), nothingExists)
	if err != nil || cfg.LearnFor != 14*24*time.Hour {
		t.Fatalf("default learning period %v, %v; want 14 days", cfg.LearnFor, err)
	}
	cfg, err = configFromEnv(env(with(complete, "ELASTIO_DBMON_LEARN_DAYS", "0")), nothingExists)
	if err != nil || cfg.LearnFor != 0 {
		t.Fatalf("LEARN_DAYS=0 gave %v, %v; want learning off", cfg.LearnFor, err)
	}
	cfg, err = configFromEnv(env(with(complete, "ELASTIO_DBMON_LEARN_DAYS", "30")), nothingExists)
	if err != nil || cfg.LearnFor != 30*24*time.Hour {
		t.Fatalf("LEARN_DAYS=30 gave %v, %v", cfg.LearnFor, err)
	}
	for _, bad := range []string{"-1", "two weeks", "1.5", "3651", "106752"} {
		if _, err := configFromEnv(env(with(complete, "ELASTIO_DBMON_LEARN_DAYS", bad)), nothingExists); err == nil || !strings.Contains(err.Error(), "ELASTIO_DBMON_LEARN_DAYS") {
			t.Errorf("LEARN_DAYS=%q was not refused by name: %v", bad, err)
		}
	}
}

// Teradata has the on-demand scan only (Phase 1), so the agent refuses to start
// without the settings that say so, naming the one that is missing.
func TestTeradataRequiresScanOnlyAndOnDemandED(t *testing.T) {
	td := with(complete, "ELASTIO_DBMON_DATABASE_URL", "teradata://dbc:hunter2@lab:1025/?sslmode=disable")
	_, err := configFromEnv(env(td), nothingExists)
	if err == nil || !strings.Contains(err.Error(), "ELASTIO_DBMON_SCAN_ONLY") {
		t.Fatalf("live monitoring was accepted for Teradata: %v", err)
	}
	_, err = configFromEnv(env(with(td, "ELASTIO_DBMON_SCAN_ONLY", "true")), nothingExists)
	if err == nil || !strings.Contains(err.Error(), "ELASTIO_DBMON_ON_DEMAND_ED") {
		t.Fatalf("Teradata without ON_DEMAND_ED was accepted: %v", err)
	}
	cfg, err := configFromEnv(env(with(td, "ELASTIO_DBMON_SCAN_ONLY", "true", "ELASTIO_DBMON_ON_DEMAND_ED", "true", "ELASTIO_DBMON_TERADATA_INCLUDE_SYSTEM", "true")), nothingExists)
	if err != nil || !cfg.TeradataIncludeSystem || !cfg.ScanOnly {
		t.Fatalf("%+v %v", cfg, err)
	}
	cfg, err = configFromEnv(env(with(td, "ELASTIO_DBMON_SCAN_ONLY", "true", "ELASTIO_DBMON_ON_DEMAND_ED", "true")), nothingExists)
	if err != nil || cfg.TeradataIncludeSystem {
		t.Fatalf("system databases must be excluded by default: %+v %v", cfg, err)
	}
}

// An invalid sslmode ends start-up, and nothing printed carries the password.
func TestTeradataBadSSLModeIsRefusedWithoutThePassword(t *testing.T) {
	bad := with(complete, "ELASTIO_DBMON_DATABASE_URL", "teradata://dbc:hunter2@lab/?sslmode=bogus", "ELASTIO_DBMON_SCAN_ONLY", "true", "ELASTIO_DBMON_ON_DEMAND_ED", "true")
	_, err := configFromEnv(env(bad), nothingExists)
	if err == nil || !strings.Contains(err.Error(), "sslmode") || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("%v", err)
	}
}

func TestPostgresURLIsUnaffectedByTheTeradataRules(t *testing.T) {
	if _, err := configFromEnv(env(complete), nothingExists); err != nil {
		t.Fatal(err)
	}
}
