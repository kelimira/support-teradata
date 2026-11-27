package agent

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

// edScans runs independently of replication. The local deployment, not a remote
// setting, authorizes SQL reads. At most one task uses one ordinary connection.
func (r *runtime) edScans(ctx context.Context) {
	if !r.cfg.OnDemandED || r.cfg.ContentAnalysis == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
		// Acquire before claiming: waiting must not consume a job's lease.
		select {
		case r.cfg.ScanGate <- struct{}{}:
		case <-ctx.Done():
			return
		}
		var work *edscan.Work
		err := r.client.call(ctx, http.MethodPost, r.client.agentPath("/ed/work"), struct{}{}, &work)
		if err != nil {
			<-r.cfg.ScanGate
			r.log.Printf("ED work poll: %v", err)
			continue
		}
		if work == nil {
			<-r.cfg.ScanGate
			continue
		}
		r.executeED(ctx, *work)
		<-r.cfg.ScanGate
	}
}
func (r *runtime) executeED(parent context.Context, work edscan.Work) {
	ctx, cancel := context.WithTimeout(parent, 61*time.Minute)
	defer cancel()
	update := func(u edscan.Update) error {
		u.Lease = work.Lease
		var reply struct {
			Cancelled bool `json:"cancelled"`
		}
		err := r.client.call(ctx, http.MethodPost, r.client.agentPath("/ed/jobs/"+work.ID), u, &reply)
		if reply.Cancelled {
			cancel()
			return context.Canceled
		}
		return err
	}
	failed := func(err error, report *edscan.Report) {
		if e := update(edscan.Update{Status: "failed", Error: err.Error(), Report: report}); e != nil {
			r.log.Printf("ED failure report: %v", e)
		}
	}
	eng, closeEngine, err := openEngine(ctx, r.cfg, r.log)
	if err != nil {
		failed(err, nil)
		return
	}
	defer closeEngine()
	if work.Kind == "discover" {
		tables, e := eng.Discover(ctx)
		if e != nil {
			failed(e, nil)
			return
		}
		if e := update(edscan.Update{Status: "completed", Tables: tables}); e != nil {
			r.log.Printf("ED discovery report: %v", e)
		}
		return
	}
	analyzer := r.analyzer
	analyzer.MaxBytes = 2 * content.DefaultMaxBytes
	var progressMu sync.Mutex
	latest := edscan.Update{Status: "scanning"}
	progressCtx, stopProgress := context.WithCancel(ctx)
	var reporters sync.WaitGroup
	reporters.Add(1)
	go func() {
		defer reporters.Done()
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-progressCtx.Done():
				return
			case <-ticker.C:
				progressMu.Lock()
				u := latest
				progressMu.Unlock()
				if e := update(u); e != nil {
					r.log.Printf("Scan progress report: %v", e)
				}
			}
		}
	}()
	report, err := edscan.Scan(ctx, eng, work, analyzer, func(u edscan.Update) error {
		progressMu.Lock()
		latest = u
		progressMu.Unlock()
		return ctx.Err()
	})
	stopProgress()
	reporters.Wait()
	if err != nil {
		if report.Consistency == "" { // the scan never started, so there is no report to send
			failed(err, nil)
		} else {
			failed(err, &report)
		}
		return
	}
	rows, bytes := int64(0), int64(0)
	for _, table := range report.Tables {
		rows += table.RowsScanned
		bytes += table.BytesScanned
	}
	if e := update(edscan.Update{Status: "completed", Report: &report, TablesCompleted: len(report.Tables), RowsScanned: rows, BytesScanned: bytes}); e != nil {
		r.log.Printf("ED completion report: %v", e)
	}
}
