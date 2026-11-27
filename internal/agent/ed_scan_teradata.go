package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"

	"github.com/elastio/database-monitoring-agent/internal/edscan/teradata"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

// runTeradataScanOnly registers a Teradata system for on-demand scans. Phase 1
// has no live monitoring for Teradata, so this is the only mode it runs in.
func runTeradataScanOnly(ctx context.Context, cfg Config) error {
	tc, err := teradataConfig(cfg)
	if err != nil {
		return errors.New("invalid database connection configuration")
	}
	eng, err := teradata.Connect(ctx, tc, cfg.Log)
	if err != nil {
		return errors.New("could not connect to the database for scan-only registration")
	}
	database, version := eng.DefaultDatabase(), eng.Version()
	_ = eng.Close(ctx) // registration needs only the identity read above
	// A scan connection identity: Teradata has no system identifier to read.
	hash := sha256.Sum256([]byte(tc.Host + ":" + strconv.Itoa(tc.Port) + "/" + tc.Database))
	name := cfg.AgentName
	if name == "" {
		name = tc.Host
	}
	client := cfg.Client
	if client == nil {
		client = NewClient(cfg.ServerURL, cfg.APIKey, cfg.AgentVersion)
	}
	if _, err = client.Register(ctx, protocol.Registration{ParentAgentID: cfg.ParentAgentID, Name: name, Host: tc.Host, Port: tc.Port, Database: database, User: tc.User, ServerVersion: version, AgentVersion: cfg.AgentVersion, SystemIdentifier: "ed-only-" + hex.EncodeToString(hash[:]), Lineage: "ed-only", ScanOnly: true, Engine: "teradata"}); err != nil {
		return err
	}
	return serveScanOnly(ctx, cfg, client, cfg.Log, false)
}
