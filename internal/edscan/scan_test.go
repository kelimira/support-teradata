package edscan

import (
	"bytes"
	"context"
	"errors"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
)

// memEngine serves in-memory tables, so the loop is tested without a database.
type memEngine struct {
	tables  map[string]*memTable
	session *memSession
}
type memTable struct {
	cols    []Column
	skipped []string
	rows    []Row
	err     error // returned by Table
	nextErr error // returned by Next on the second call
	block   bool  // Next waits for the context
}

func (e *memEngine) Discover(context.Context) ([]Table, error) { return nil, nil }
func (e *memEngine) Close(context.Context) error               { return nil }
func (e *memEngine) Open(context.Context, Work) (Session, error) {
	e.session = &memSession{e: e}
	return e.session, nil
}

type memSession struct {
	e                *memEngine
	finished, abort  bool
	batchSizes       []int
	readerClosedWith []bool
}

func (s *memSession) Consistency() string                    { return "per_table" }
func (s *memSession) SnapshotAt() *time.Time                 { return nil }
func (s *memSession) Now(context.Context) (time.Time, error) { return time.Unix(1000, 0).UTC(), nil }
func (s *memSession) Finish(context.Context) error           { s.finished = true; return nil }
func (s *memSession) Abort()                                 { s.abort = true }
func (s *memSession) Table(_ context.Context, t Table) (TableReader, error) {
	m := s.e.tables[t.Name]
	if m.err != nil {
		return nil, m.err
	}
	return &memReader{s: s, t: m}, nil
}

type memReader struct {
	s     *memSession
	t     *memTable
	calls int
}

func (r *memReader) Columns() []Column        { return r.t.cols }
func (r *memReader) SkippedColumns() []string { return r.t.skipped }
func (r *memReader) Close(context.Context) error {
	r.s.readerClosedWith = append(r.s.readerClosedWith, true)
	return nil
}
func (r *memReader) Next(ctx context.Context, max int) ([]Row, error) {
	r.calls++
	if r.t.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if r.t.nextErr != nil && r.calls > 1 {
		return nil, r.t.nextErr
	}
	n := min(max, len(r.t.rows))
	r.s.batchSizes = append(r.s.batchSizes, n)
	out := r.t.rows[:n]
	r.t.rows = r.t.rows[n:]
	return out, nil
}

type verdictDetector struct{ verdict ed.Classification }

func (d verdictDetector) AnalyzeFile(context.Context, string, ed.Parameters) (ed.Result, error) {
	return ed.Result{Classification: d.verdict}, nil
}

func analyzer(t *testing.T, v ed.Classification) content.Analyzer {
	return content.Analyzer{Detector: verdictDetector{v}, Dir: t.TempDir(), MinBytes: 2048, MaxBytes: 2 * content.DefaultMaxBytes, Timeout: time.Second}
}

func textRows(n, size int) []Row {
	v := strings.Repeat("a", size)
	rows := make([]Row, n)
	for i := range rows {
		rows[i] = Row{{Value: &v}}
	}
	return rows
}

func scan(t *testing.T, tbl *memTable, typ string, verdict ed.Classification, rows int) (Report, *memSession, error) {
	t.Helper()
	e := &memEngine{tables: map[string]*memTable{"t": tbl}}
	w := Work{ScanType: typ, Tables: []Table{{Schema: "s", Name: "t"}}, BatchRows: 16, MaxSeconds: 30}
	r, err := Scan(t.Context(), e, w, analyzer(t, verdict), func(Update) error { return nil })
	return r, e.session, err
}

func TestScanOutcomeTable(t *testing.T) {
	one := func(rows []Row) *memTable { return &memTable{cols: []Column{{Name: "c"}}, rows: rows} }
	over := []Row{{{Oversized: true}}}
	cases := []struct {
		name, typ, outcome, coverage, detail string
		verdict                              ed.Classification
		tbl                                  *memTable
	}{
		{"clean", "encryption", "clean", "complete", "", ed.NotEncrypted, one(textRows(40, 100))},
		{"encrypted column", "encryption", "detected", "complete", "Encrypted values found in column c", ed.Encrypted, one(textRows(40, 100))},
		{"below minimum bytes", "encryption", "inconclusive", "partial", "below the detector minimum of 2048", ed.NotEncrypted, one(textRows(2, 10))},
		{"oversized value", "encryption", "inconclusive", "partial", "Oversized values were excluded to bound resource use.", ed.NotEncrypted, one(append(textRows(40, 100), over...))},
		{"undecodable classification", "encryption", "inconclusive", "partial", "ED could not classify all column data.", ed.Inconclusive, one(textRows(40, 100))},
		{"corruption detected", "corruption", "detected", "complete", "Corrupted values found in column c", ed.Corrupt, one(textRows(3, 100))},
		{"corruption never clean", "corruption", "inconclusive", "partial", "corruption all-clear", ed.NotEncrypted, one(textRows(3, 100))},
		{"no scannable column", "encryption", "clean", "complete", "No character or byte columns.", ed.NotEncrypted, &memTable{rows: textRows(3, 1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, s, err := scan(t, c.tbl, c.typ, c.verdict, 0)
			if err != nil {
				t.Fatal(err)
			}
			if r.Outcome != c.outcome || r.Coverage != c.coverage || !strings.Contains(r.Tables[0].Detail, c.detail) {
				t.Fatalf("report %+v", r)
			}
			if r.Consistency != "per_table" || r.SnapshotAt != nil || !s.finished || len(s.readerClosedWith) != 1 {
				t.Fatalf("session not honoured: %+v %+v", r, s)
			}
		})
	}
}

func TestScanNamesSkippedColumnsWithoutMakingTheTableInconclusive(t *testing.T) {
	tbl := &memTable{cols: []Column{{Name: "c"}}, skipped: []string{"id", "created"}, rows: textRows(40, 100)}
	r, _, err := scan(t, tbl, "encryption", ed.NotEncrypted, 0)
	if err != nil || r.Outcome != "clean" || !strings.Contains(r.Tables[0].Detail, "id, created") {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestScanBatchesNeverExceedBatchRows(t *testing.T) {
	tbl := &memTable{cols: []Column{{Name: "c"}}, rows: textRows(100, 100)}
	_, s, err := scan(t, tbl, "encryption", ed.NotEncrypted, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range s.batchSizes {
		if n > 16 {
			t.Fatalf("batch of %d rows", n)
		}
	}
}

func TestScanTableErrorStopsTheScanAndIsPartial(t *testing.T) {
	r, s, err := scan(t, &memTable{err: errors.New("table changed since discovery; discover tables again")}, "encryption", ed.NotEncrypted, 0)
	if err == nil || r.Outcome != "inconclusive" || r.Coverage != "partial" || r.Tables[0].Detail != err.Error() || !s.abort {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestScanReadErrorClosesTheReader(t *testing.T) {
	tbl := &memTable{cols: []Column{{Name: "c"}}, rows: textRows(40, 10), nextErr: errors.New("boom")}
	_, s, err := scan(t, tbl, "encryption", ed.NotEncrypted, 0)
	if err == nil || len(s.readerClosedWith) != 1 {
		t.Fatalf("%v closed=%d", err, len(s.readerClosedWith))
	}
}

func TestScanCancelStopsAMidTableRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	e := &memEngine{tables: map[string]*memTable{"t": {cols: []Column{{Name: "c"}}, block: true}}}
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	r, err := Scan(ctx, e, Work{Tables: []Table{{Name: "t"}}, BatchRows: 16, MaxSeconds: 30}, analyzer(t, ed.NotEncrypted), func(Update) error { return nil })
	if !errors.Is(err, context.Canceled) || r.Coverage != "partial" || len(e.session.readerClosedWith) != 1 {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestScanLimitsFailBeforeTheEngineIsTouched(t *testing.T) {
	bad := []Work{{BatchRows: 15, MaxSeconds: 30}, {BatchRows: 257, MaxSeconds: 30}, {BatchRows: 16, PauseMS: -1, MaxSeconds: 30}, {BatchRows: 16, PauseMS: 5001, MaxSeconds: 30}, {BatchRows: 16, MaxSeconds: 29}, {BatchRows: 16, MaxSeconds: 3601}, {BatchRows: 16, MaxSeconds: 30, ScanType: "other"}}
	for _, w := range bad {
		e := &memEngine{}
		if _, err := Scan(t.Context(), e, w, analyzer(t, ed.NotEncrypted), nil); err == nil || e.session != nil {
			t.Errorf("%+v accepted: %v", w, err)
		}
	}
}

func TestPauseFor(t *testing.T) {
	cases := []struct {
		pauseMS int
		elapsed time.Duration
		want    time.Duration
	}{{0, time.Second, 0}, {100, 10 * time.Millisecond, 100 * time.Millisecond}, {100, 400 * time.Millisecond, 400 * time.Millisecond}, {5000, 9 * time.Second, 5 * time.Second}}
	for _, c := range cases {
		if got := pauseFor(c.pauseMS, c.elapsed); got != c.want {
			t.Errorf("pauseFor(%d,%v)=%v want %v", c.pauseMS, c.elapsed, got, c.want)
		}
	}
}

// The scan loop and the Teradata engine must stay free of the PostgreSQL driver,
// and nothing but the Teradata engine may import the Teradata driver.
func TestOnlyTheEnginesImportTheirDrivers(t *testing.T) {
	check := func(dir string, banned map[string][]string) {
		files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
		if len(files) == 0 {
			t.Fatalf("no Go files in %s: the check would pass for nothing", dir)
		}
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			parsed, err := parser.ParseFile(token.NewFileSet(), f, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range parsed.Imports {
				path := strings.Trim(imp.Path.Value, `"`)
				for prefix, allowed := range banned {
					if strings.HasPrefix(path, prefix) && !slices.Contains(allowed, filepath.Base(f)) {
						t.Errorf("%s imports %s", f, path)
					}
				}
			}
		}
	}
	check(".", map[string][]string{"github.com/jackc/pgx": {"postgres.go"}, "github.com/atl3/" + "go-sql-teradata": nil, "database/sql": nil})
	check("teradata", map[string][]string{"github.com/jackc/pgx": nil})
	// Only edscan/teradata may name the Teradata driver anywhere in the module.
	err := filepath.WalkDir("../..", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".go") || strings.Contains(filepath.ToSlash(p), "internal/edscan/teradata/") {
			return err
		}
		b, _ := os.ReadFile(p)
		if bytes.Contains(b, []byte("atl3/"+"go-sql-teradata")) {
			t.Errorf("%s imports the Teradata driver", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
