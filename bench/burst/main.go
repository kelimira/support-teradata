// Command burst measures the agent's path for one very large transaction
// without Docker or PostgreSQL: pgoutput wire messages for a DELETE of -delete
// rows and then an INSERT of -insert rows go through the same packages the
// agent runs (pgoutput source, minimiser, pipeline, file ledger, windower,
// judge), against an in-memory server. It prints the peak live heap, the
// allocations, and the time each stage took, so a change to that path can be
// measured in seconds. The container rig (bench/run.sh burst) is what the
// numbers in a release are quoted from; this is for iterating.
//
//	go run ./bench/burst -delete 1000000 -insert 500000
//	go run ./bench/burst -cpuprofile cpu.pprof -heapprofile heap.pprof
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/minimize"
	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
	"github.com/elastio/database-monitoring-agent/internal/pipeline"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/sizes"
	"github.com/elastio/database-monitoring-agent/internal/sizing"
	"github.com/elastio/database-monitoring-agent/internal/window"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

func main() {
	deletes := flag.Int("delete", 1_000_000, "rows in the DELETE transaction")
	inserts := flag.Int("insert", 500_000, "rows in the INSERT transaction")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile here")
	heapProfile := flag.String("heapprofile", "", "write a heap profile, taken at the peak sample, here")
	memory := flag.Int("memory", 512, "the task memory, MiB, to set GOMEMLIMIT and the transaction budget from as the agent does; 0 for neither")
	flag.Parse()

	var budget pgoutput.Budget
	if *memory > 0 {
		task := int64(*memory) << 20
		debug.SetMemoryLimit(sizing.GoLimit(task))
		budget = pgoutput.Budget{Bytes: sizing.TaskBudget(*memory), MemoryLimit: task}
		fmt.Printf("task %d MiB: GOMEMLIMIT %d MiB, transaction budget %d MiB\n",
			*memory, sizing.GoLimit(task)>>20, budget.Bytes>>20)
	}

	dir, err := os.MkdirTemp("", "dbmon-burst-")
	must(err)
	defer os.RemoveAll(dir)

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		must(err)
		must(pprof.StartCPUProfile(f))
		defer pprof.StopCPUProfile()
	}
	peak := watchHeap(*heapProfile)

	led, err := ledger.OpenFile(filepath.Join(dir, "ledger"))
	must(err)
	defer led.Close()
	m, err := minimize.New([]byte("0123456789abcdef0123456789abcdef"), "sys")
	must(err)
	store := &store{}
	w := &windower.Windower{
		SourceID: "sys", Lineage: "sys-1", Ledger: led, Pruner: led, Store: store,
		Policy: window.DefaultPolicy(),
		Sizes: func(context.Context) (sizes.Estimate, error) {
			return sizes.Estimate{Rows: map[string]int{"public.bench_burst": *deletes}}, nil
		},
		Quiet: func() (time.Duration, bool) { return 2 * time.Minute, true },
	}

	ctx := context.Background()
	lsn := uint64(0x1000000)
	commitAt := time.Now().Add(-time.Hour)
	var stage []string
	run := func(name string, msgs func(emit func([]byte))) {
		start := time.Now()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)

		t := &transport{}
		msgs(t.add)
		src := pgoutput.NewSource("sys", "sys-1", t)
		src.SetBudget(budget)
		// The agent minimises every change; how depends on the build.
		var s interface {
			Envelopes(context.Context) (<-chan evidence.Envelope, <-chan error)
		} = &minimizing{src: src, m: m}
		if pc, ok := any(src).(interface {
			TransformChanges(func(evidence.Change) evidence.Change)
		}); ok {
			if mc, ok := any(m).(interface {
				Change(evidence.Change) evidence.Change
			}); ok {
				pc.TransformChanges(mc.Change)
				s = src
			}
		}
		p := pipeline.New(&envSource{s: s, ack: src}, led)
		if err := p.Run(ctx); err != nil && !errors.Is(err, io.EOF) {
			must(err)
		}
		ingested := time.Since(start)

		must(w.Tick(ctx))
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		stage = append(stage, fmt.Sprintf("%-7s ingest %6.2fs  judge %6.2fs  allocs %d  alloc %.0f MiB",
			name, ingested.Seconds(), (time.Since(start)-ingested).Seconds(),
			after.Mallocs-before.Mallocs, float64(after.TotalAlloc-before.TotalAlloc)/(1<<20)))
	}

	rel := relation()
	run("delete", func(emit func([]byte)) {
		emit(rel)
		lsn += 0x100
		emit(begin(lsn, commitAt))
		for i := 1; i <= *deletes; i++ {
			emit(deleteMsg(i))
		}
		emit(commit(lsn, lsn+0x10, commitAt))
	})
	commitAt = commitAt.Add(5 * time.Minute)
	run("insert", func(emit func([]byte)) {
		emit(rel)
		lsn += 0x100
		emit(begin(lsn, commitAt))
		for i := 1; i <= *inserts; i++ {
			emit(insertMsg(i))
		}
		emit(commit(lsn, lsn+0x10, commitAt))
	})

	var total runtime.MemStats
	runtime.ReadMemStats(&total)
	for _, s := range stage {
		fmt.Println(s)
	}
	rows := *deletes + *inserts
	fmt.Printf("windows %d, findings %v\n", len(store.windows), store.findings())
	for _, w := range store.windows {
		for _, f := range w.Findings {
			if o := f.Oversized; o != nil {
				fmt.Printf("oversized: %d transaction(s), held %d MiB estimated, budget %d MiB, recommended %d MiB\n",
					len(o.Transactions), o.Transactions[0].HeldBytes>>20, o.BudgetBytes>>20, o.RecommendedTaskMemoryMiB)
			}
		}
	}
	heap, live := peak()
	fmt.Printf("peak heap %.1f MiB, peak live heap %.1f MiB, allocs/row %.1f, alloc bytes/row %.0f\n",
		float64(heap)/(1<<20), float64(live)/(1<<20), float64(total.Mallocs)/float64(rows), float64(total.TotalAlloc)/float64(rows))
}

// watchHeap samples the heap every 5 ms and returns the highest heap (live
// objects and garbage not yet swept, which is what the process must have
// room for under GOGC alone) and the highest live heap as of a GC mark (what
// it must have room for under a memory limit).
func watchHeap(profile string) func() (heap, live uint64) {
	var maxHeap, maxLive atomic.Uint64
	var mu sync.Mutex
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/gc/heap/live:bytes"}}
	go func() {
		for {
			metrics.Read(sample)
			if v := sample[0].Value.Uint64(); v > maxHeap.Load() {
				maxHeap.Store(v)
			}
			if v := sample[1].Value.Uint64(); v > maxLive.Load() {
				maxLive.Store(v)
				if profile != "" && mu.TryLock() {
					if f, err := os.Create(profile); err == nil {
						_ = pprof.Lookup("heap").WriteTo(f, 0)
						f.Close()
					}
					mu.Unlock()
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return func() (uint64, uint64) { return maxHeap.Load(), maxLive.Load() }
}

// minimizing is the agent's wrapper for a source that cannot minimise as it
// decodes: the whole transaction, then a minimised copy of it.
type minimizing struct {
	src *pgoutput.Source
	m   *minimize.Minimizer
}

func (s *minimizing) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	in, errs := s.src.Envelopes(ctx)
	out := make(chan evidence.Envelope)
	go func() {
		defer close(out)
		for e := range in {
			out <- s.m.Envelope(e)
		}
	}()
	return out, errs
}

type envSource struct {
	s interface {
		Envelopes(context.Context) (<-chan evidence.Envelope, <-chan error)
	}
	ack *pgoutput.Source
}

func (e *envSource) ID() string { return "sys" }
func (e *envSource) Envelopes(ctx context.Context) (<-chan evidence.Envelope, <-chan error) {
	return e.s.Envelopes(ctx)
}
func (e *envSource) Acknowledge(ctx context.Context, p evidence.Position) error {
	return e.ack.Acknowledge(ctx, p)
}
func (e *envSource) Close() error { return nil }

// transport replays prepared messages, then ends the stream.
type transport struct {
	msgs [][]byte
	i    int
}

func (t *transport) add(m []byte) { t.msgs = append(t.msgs, m) }
func (t *transport) Next(context.Context) ([]byte, error) {
	if t.i == len(t.msgs) {
		return nil, io.EOF
	}
	m := t.msgs[t.i]
	t.msgs[t.i] = nil
	t.i++
	return m, nil
}
func (t *transport) Confirm(context.Context, uint64) error { return nil }
func (t *transport) Close() error                          { return nil }

// store is the server, in memory, answering review as the platform does.
type store struct {
	mu      sync.Mutex
	windows []protocol.JudgedWindow
}

func (s *store) LastWindowEnd(context.Context, string) (evidence.Position, bool, error) {
	return evidence.Position{}, false, nil
}
func (s *store) RulesConfig(context.Context) (rules.Config, error) {
	return protocol.RulesConfig{ProportionThreshold: 0.6}.Config(), nil
}
func (s *store) SaveSnapshot(context.Context, time.Time, map[string]int) (string, error) {
	return "snap", nil
}
func (s *store) SaveWindow(_ context.Context, w protocol.JudgedWindow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.windows = append(s.windows, w)
	return nil
}
func (s *store) FindingsUnderReview(_ context.Context, since time.Time) ([]protocol.UnderReview, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []protocol.UnderReview
	for _, w := range s.windows {
		for _, f := range w.Findings {
			if f.Detector == rules.DetectorBulkDeletion && f.Verdict == rules.VerdictFinding && w.LastCommitAt.After(since) {
				out = append(out, protocol.UnderReview{DetectionID: f.FindingID, Lineage: w.Lineage, From: w.From, To: w.To})
			}
		}
	}
	return out, nil
}
func (s *store) ResolveExplained(context.Context, string, string) error { return nil }
func (s *store) findings() []string {
	var out []string
	for _, w := range s.windows {
		for _, f := range w.Findings {
			out = append(out, string(f.Detector)+"/"+string(f.Verdict)+"/"+string(f.Severity))
		}
	}
	return out
}

// pgoutput wire messages, as PostgreSQL sends them.

func u16(v uint16) []byte  { return binary.BigEndian.AppendUint16(nil, v) }
func u32(v uint32) []byte  { return binary.BigEndian.AppendUint32(nil, v) }
func u64(v uint64) []byte  { return binary.BigEndian.AppendUint64(nil, v) }
func cstr(s string) []byte { return append([]byte(s), 0) }

var pgEpoch = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func pgTime(t time.Time) []byte { return u64(uint64(t.Sub(pgEpoch).Microseconds())) }

func begin(lsn uint64, at time.Time) []byte {
	m := append([]byte{'B'}, u64(lsn)...)
	m = append(m, pgTime(at)...)
	return append(m, u32(42)...)
}

func commit(lsn, end uint64, at time.Time) []byte {
	m := append([]byte{'C', 0}, u64(lsn)...)
	m = append(m, u64(end)...)
	return append(m, pgTime(at)...)
}

// bench_burst (id bigint primary key, payload text, n int, created_at timestamptz)
func relation() []byte {
	m := append([]byte{'R'}, u32(16400)...)
	m = append(m, cstr("public")...)
	m = append(m, cstr("bench_burst")...)
	m = append(m, 'd')
	m = append(m, u16(4)...)
	for i, c := range []struct {
		name string
		oid  uint32
	}{{"id", 20}, {"payload", 25}, {"n", 23}, {"created_at", 1184}} {
		key := byte(0)
		if i == 0 {
			key = 1
		}
		m = append(m, key)
		m = append(m, cstr(c.name)...)
		m = append(m, u32(c.oid)...)
		m = append(m, u32(0xffffffff)...)
	}
	return m
}

func text(m []byte, s string) []byte {
	m = append(m, 't')
	m = append(m, u32(uint32(len(s)))...)
	return append(m, s...)
}

// A DELETE under the default identity carries a key tuple: the key, and NULL
// for every other column.
func deleteMsg(id int) []byte {
	m := append([]byte{'D'}, u32(16400)...)
	m = append(m, 'K')
	m = append(m, u16(4)...)
	m = text(m, strconv.Itoa(id))
	return append(m, 'n', 'n', 'n')
}

func insertMsg(id int) []byte {
	m := append([]byte{'I'}, u32(16400)...)
	m = append(m, 'N')
	m = append(m, u16(4)...)
	m = text(m, strconv.Itoa(id))
	m = text(m, fmt.Sprintf("%032x%032x", id*2654435761, id*40503))
	m = text(m, strconv.Itoa(id%97))
	return text(m, "2026-09-24 15:00:00.123456+00")
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
