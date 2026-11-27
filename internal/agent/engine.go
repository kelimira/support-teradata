package agent

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/edscan"
	"github.com/elastio/database-monitoring-agent/internal/edscan/teradata"
	"github.com/jackc/pgx/v5"
)

// isTeradata picks the engine from the URL scheme; everything else is PostgreSQL.
func isTeradata(databaseURL string) bool {
	return strings.HasPrefix(strings.ToLower(databaseURL), "teradata:")
}

// teradataConfig parses the URL once, with the include-system switch applied.
func teradataConfig(cfg Config) (teradata.Config, error) {
	c, err := teradata.ParseURL(cfg.DatabaseURL)
	c.IncludeSystem = cfg.TeradataIncludeSystem
	return c, err
}

// openEngine connects for one ED job. The returned function releases the
// connection. Messages never carry the connection URL, which holds a password.
func openEngine(ctx context.Context, cfg Config, logger *log.Logger) (edscan.Engine, func(), error) {
	if isTeradata(cfg.DatabaseURL) {
		tc, err := teradataConfig(cfg)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid scan connection configuration")
		}
		eng, err := teradata.Connect(ctx, tc, logger)
		if err != nil {
			return nil, nil, fmt.Errorf("could not connect for ED scan")
		}
		return eng, func() {
			c, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			_ = eng.Close(c) // the scan is over; a failed close leaves nothing to report
		}, nil
	}
	dial, err := newDialer(cfg.DatabaseURL, "", "")
	if err != nil {
		return nil, nil, err
	}
	conf, err := pgx.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid scan connection configuration")
	}
	conf.Config = *dial.plain.Copy()
	conf.RuntimeParams["application_name"] = "elastio-ed-scan"
	conf.ConnectTimeout = 5 * time.Second
	conn, err := pgx.ConnectConfig(ctx, conf)
	if err != nil {
		return nil, nil, fmt.Errorf("could not connect for ED scan")
	}
	closeConn := func() {
		c, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = conn.Close(c) // the scan is over; a failed close leaves nothing to report
	}
	var locked bool
	if err = conn.QueryRow(ctx, "SELECT pg_try_advisory_lock(17072001)").Scan(&locked); err != nil || !locked {
		closeConn()
		return nil, nil, fmt.Errorf("another ED scan is active on this database")
	}
	return edscan.NewPostgres(conn), closeConn, nil
}
