package agent

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/serverdb"
	"github.com/jackc/pgx/v5"
)

type databaseWorker struct {
	target serverdb.Target
	stop   context.CancelFunc
	done   chan struct{}
}

// One deployment manages separate database runtimes. The server supplies only
// database names, never a host, connection string, or credential. Children have
// independent ledgers, replication slots, identities, status and job progress.
func (r *runtime) serverDatabases(ctx context.Context) {
	if !r.cfg.OnDemandED || r.cfg.ParentAgentID != "" || r.cfg.Dialer != nil {
		return
	}
	dial, err := newDialer(r.cfg.DatabaseURL, "", "")
	if err != nil {
		return
	}
	base, err := pgx.ParseConfig(r.cfg.DatabaseURL)
	if err != nil {
		return
	}
	base.Config = *dial.plain.Copy()
	workers := map[string]*databaseWorker{}
	var wg sync.WaitGroup
	defer func() {
		for _, w := range workers {
			w.stop()
		}
		wg.Wait()
	}()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		var work serverdb.Work
		err = r.client.call(ctx, http.MethodGet, r.client.agentPath("/server/work"), nil, &work)
		if err != nil {
			var se *StatusError
			var auth *AuthError
			if errors.As(err, &auth) || (errors.As(err, &se) && se.Status == 404) {
				for id, w := range workers {
					w.stop()
					<-w.done
					if w.target.Monitor {
						c := base.Copy()
						c.Database = w.target.Database
						if e := serverdb.Release(ctx, c, w.target); e != nil {
							r.log.Printf("managed replication cleanup failed for %s; inspect its inactive slot", w.target.Database)
						}
					}
					delete(workers, id)
				}
			}
			continue
		}
		if work.Discover && !work.Disabled {
			catalog, e := serverdb.Discover(ctx, base)
			if e != nil {
				catalog.Error = e.Error()
			}
			if e = r.client.call(ctx, http.MethodPost, r.client.agentPath("/server/catalog"), catalog, nil); e != nil {
				r.log.Printf("server catalog upload failed")
			}
		}
		wanted := map[string]serverdb.Target{}
		if !work.Disabled {
			for _, t := range work.Targets {
				if t.Database != base.Database {
					wanted[t.ID] = t
				}
			}
		}
		for id, w := range workers {
			target, keep := wanted[id]
			if keep && target.Monitor == w.target.Monitor {
				continue
			}
			w.stop()
			<-w.done
			delete(workers, id)
			if w.target.Monitor {
				c := base.Copy()
				c.Database = w.target.Database
				if e := serverdb.Release(ctx, c, w.target); e != nil {
					r.log.Printf("managed replication cleanup failed for %s; inspect its inactive slot", w.target.Database)
				}
			}
		}
		for id, t := range wanted {
			if _, ok := workers[id]; ok {
				continue
			}
			c := base.Copy()
			c.Database = t.Database
			if e := serverdb.ValidateTarget(t, c); e != nil {
				r.log.Printf("invalid managed database target")
				continue
			}
			child := r.cfg
			// Reserve a bounded share for each of the maximum 32 children;
			// adding databases must not multiply the deployment's memory budget.
			budget := r.cfg.TransactionBudget
			if budget <= 0 {
				budget = r.cfg.Resources.Budget()
			}
			child.TransactionBudget = max(1, budget/33)
			if r.cfg.ContentAnalysis != nil {
				analysis := *r.cfg.ContentAnalysis
				total := analysis.TotalBytes
				if total <= 0 {
					total = content.DefaultTotalBytes
				}
				analysis.TotalBytes = max(1, total/33)
				child.ContentAnalysis = &analysis
			}
			child.ParentAgentID = r.client.AgentID()
			child.AgentName = t.Name
			child.Client = nil
			child.Dialer = nil
			// pgx.ConnString preserves the original DSN even after Database changes.
			child.DatabaseURL = databaseURL(r.cfg.DatabaseURL, t.Database)
			child.Slot = t.Slot
			child.Publication = t.Publication
			child.ScanOnly = !t.Monitor
			child.LedgerPath = filepath.Join(filepath.Dir(r.cfg.LedgerPath), "databases", t.ID, "ledger")
			if e := os.MkdirAll(filepath.Dir(child.LedgerPath), 0700); e != nil {
				r.log.Printf("could not create a child database ledger directory")
				continue
			}
			childCtx, stop := context.WithCancel(ctx)
			w := &databaseWorker{target: t, stop: stop, done: make(chan struct{})}
			workers[id] = w
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer close(w.done)
				refreshDone := make(chan struct{})
				if t.Monitor {
					go func() {
						defer close(refreshDone)
						tick := time.NewTicker(time.Minute)
						defer tick.Stop()
						for {
							select {
							case <-childCtx.Done():
								return
							case <-tick.C:
								if e := serverdb.Prepare(childCtx, c, t); e != nil && childCtx.Err() == nil {
									r.log.Printf("managed publication refresh needs attention for %s: %v", t.Database, e)
								}
							}
						}
					}()
				} else {
					close(refreshDone)
				}
				defer func() { <-refreshDone }()
				for childCtx.Err() == nil {
					if t.Monitor {
						if e := serverdb.Prepare(childCtx, c, t); e != nil {
							r.log.Printf("database %s monitoring setup needs attention: %v", t.Database, e)
							select {
							case <-childCtx.Done():
								return
							case <-time.After(30 * time.Second):
							}
							continue
						}
					}
					if e := Run(childCtx, child); e != nil && childCtx.Err() == nil {
						r.log.Printf("database %s worker failed: %v", t.Database, e)
					}
					select {
					case <-childCtx.Done():
						return
					case <-time.After(30 * time.Second):
					}
				}
			}()
		}
	}
}

func databaseURL(original, database string) string {
	u, err := url.Parse(original)
	if err == nil && (u.Scheme == "postgres" || u.Scheme == "postgresql") {
		u.Path = "/" + database
		u.RawPath = "/" + url.PathEscape(database)
		q := u.Query()
		q.Del("database")
		q.Del("dbname")
		u.RawQuery = q.Encode()
		return u.String()
	}
	return original + " dbname='" + strings.ReplaceAll(strings.ReplaceAll(database, "\\", "\\\\"), "'", "\\'") + "'"
}
