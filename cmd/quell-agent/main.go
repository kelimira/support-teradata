// Command quell-agent watches one PostgreSQL database for ever and reports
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
// # It never creates or drops a slot
//
// A slot is what holds write-ahead log on the server, so creating one is an
// operational act with a disk-space consequence and dropping one destroys the
// client's place in the stream. Both belong to whoever runs the database.
//
// # Configuration
//
// Everything comes from the environment, so a container needs no file:
//
//	QUELL_SERVER_URL     base URL the contract's paths are appended to (required)
//	QUELL_API_KEY        bearer token (required; never logged)
//	QUELL_DATABASE_URL   postgres:// URL (required); replication=database is
//	                     added for the stream, sslmode=verify-full when unset
//	QUELL_SLOT           an existing pgoutput slot (required)
//	QUELL_PUBLICATION    the publication whose tables are streamed (required)
//	QUELL_AGENT_NAME     what the UI shows; default: the database host
//	QUELL_LEDGER_PATH    default /var/lib/quell/ledger
//	QUELL_HASH_SECRET    key for minimising evidence, at least 32 bytes; when
//	                     unset one is generated and kept beside the ledger
//
// Exit status: 0 on SIGINT or SIGTERM, 2 for configuration that cannot be
// used, 1 for a failure the agent cannot retry (a protocol it does not speak,
// a database name another server already owns, a ledger it cannot open).
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/elastio/database-monitoring-agent/internal/agent"
)

// version is what the X-Quell-Agent header carries. Set at build time with
// -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run())
}

func run() int {
	logger := log.New(os.Stderr, "quell-agent: ", log.LstdFlags)

	cfg, err := configFromEnv(os.Getenv)
	if err != nil {
		logger.Print(err)
		return 2
	}
	cfg.Log = logger
	cfg.AgentVersion = version

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := agent.Run(ctx, cfg); err != nil {
		logger.Print(err)
		return 1
	}
	logger.Print("stopped")
	return 0
}

// configFromEnv reads the environment. It is a function of a lookup so the
// refusals can be tested without touching the process environment.
func configFromEnv(get func(string) string) (agent.Config, error) {
	cfg := agent.Config{
		ServerURL:   get("QUELL_SERVER_URL"),
		APIKey:      get("QUELL_API_KEY"),
		DatabaseURL: get("QUELL_DATABASE_URL"),
		Slot:        get("QUELL_SLOT"),
		Publication: get("QUELL_PUBLICATION"),
		AgentName:   get("QUELL_AGENT_NAME"),
		LedgerPath:  get("QUELL_LEDGER_PATH"),
	}
	if cfg.LedgerPath == "" {
		cfg.LedgerPath = "/var/lib/quell/ledger"
	}
	if s := get("QUELL_HASH_SECRET"); s != "" {
		if len(s) < 32 {
			return cfg, errors.New("QUELL_HASH_SECRET must be at least 32 bytes; a short one makes hashed keys recoverable by enumeration")
		}
		cfg.HashSecret = []byte(s)
	}
	var missing []string
	for _, v := range []struct{ name, value string }{
		{"QUELL_SERVER_URL", cfg.ServerURL},
		{"QUELL_API_KEY", cfg.APIKey},
		{"QUELL_DATABASE_URL", cfg.DatabaseURL},
		{"QUELL_SLOT", cfg.Slot},
		{"QUELL_PUBLICATION", cfg.Publication},
	} {
		if v.value == "" {
			missing = append(missing, v.name)
		}
	}
	if len(missing) > 0 {
		return cfg, fmt.Errorf("not set: %v", missing)
	}
	return cfg, nil
}
