package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/jackc/pgx/v5"
)

// A scan-only deployment needs CONNECT and SELECT, never a replication slot,
// publication, ledger, or REPLICATION privilege.
func runScanOnly(ctx context.Context, cfg Config) error {
	if !cfg.OnDemandED || cfg.ContentAnalysis == nil {
		return errors.New("scan-only mode requires ON_DEMAND_ED=true and an ED_ADDR")
	}
	if isTeradata(cfg.DatabaseURL) {
		return runTeradataScanOnly(ctx, cfg)
	}
	dial, err := newDialer(cfg.DatabaseURL, "", "")
	if err != nil {
		return err
	}
	conf, err := pgx.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return errors.New("invalid database connection configuration")
	}
	conf.Config = *dial.plain.Copy()
	conf.ConnectTimeout = 5 * time.Second
	conn, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return errors.New("could not connect to the database for scan-only registration")
	}
	var database, version string
	err = conn.QueryRow(ctx, "SELECT current_database(),current_setting('server_version')").Scan(&database, &version)
	_ = conn.Close(ctx)
	if err != nil {
		return err
	}
	// This is a scan connection identity, explicitly separate from IDENTIFY_SYSTEM.
	hash := sha256.Sum256([]byte(dial.plain.Host + ":" + strconv.Itoa(int(dial.plain.Port)) + "/" + database))
	name := cfg.AgentName
	if name == "" {
		name = dial.plain.Host
	}
	client := cfg.Client
	if client == nil {
		client = NewClient(cfg.ServerURL, cfg.APIKey, cfg.AgentVersion)
	}
	_, err = client.Register(ctx, protocol.Registration{ParentAgentID: cfg.ParentAgentID, Name: name, Host: dial.plain.Host, Port: int(dial.plain.Port), Database: database, User: dial.plain.User, ServerVersion: version, AgentVersion: cfg.AgentVersion, SystemIdentifier: "ed-only-" + hex.EncodeToString(hash[:]), Lineage: "ed-only", ScanOnly: true})
	if err != nil {
		return err
	}
	return serveScanOnly(ctx, cfg, client, cfg.Log, true)
}

// serveScanOnly answers jobs and heartbeats until the context ends. Only
// PostgreSQL lists the other databases of its server; a Teradata logon already
// reaches the whole system through discovery.
func serveScanOnly(ctx context.Context, cfg Config, client *Client, logger *log.Logger, serverDBs bool) error {
	r := &runtime{cfg: cfg, client: client, log: logger}
	var err error
	if err = r.contentAnalysis(cfg.ContentAnalysis); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var jobs sync.WaitGroup
		jobs.Add(2)
		go func() { defer jobs.Done(); r.edScans(ctx) }()
		go func() {
			defer jobs.Done()
			if serverDBs {
				r.serverDatabases(ctx)
			}
		}()
		jobs.Wait()
	}()
	defer func() { <-done }()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		_, err = client.Heartbeat(ctx, protocol.Heartbeat{EDScanVersion: r.edScanVersion, At: time.Now().UTC(), Status: protocol.StatusConnecting, Detail: "On-demand ED ready; replication monitoring is off", EDScans: true})
		if err != nil && ctx.Err() == nil {
			cfg.Log.Printf("scan-only heartbeat: %v", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
