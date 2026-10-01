package edscan

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/jackc/pgx/v5"
)

type countingDetector struct {
	bytes   int
	files   int
	largest int
}

func (d *countingDetector) AnalyzeFile(_ context.Context, path string, _ ed.Parameters) (ed.Result, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return ed.Result{}, err
	}
	d.bytes += len(b)
	d.files++
	if len(b) > d.largest {
		d.largest = len(b)
	}
	return ed.Result{Classification: ed.NotEncrypted}, nil
}
func TestScanChunksDoNotSampleOrRetainScratch(t *testing.T) {
	dsn := os.Getenv("ED_SCAN_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err = conn.Exec(ctx, "CREATE SCHEMA ed_reader_test; CREATE TABLE ed_reader_test.notes(note text)"); err != nil {
		t.Fatal(err)
	}
	defer conn.Exec(context.Background(), "DROP SCHEMA ed_reader_test CASCADE")
	value := strings.Repeat("ordinary customer notes; ", 300)
	for i := 0; i < 64; i++ {
		if _, err = conn.Exec(ctx, "INSERT INTO ed_reader_test.notes VALUES($1)", value); err != nil {
			t.Fatal(err)
		}
	}
	tables, err := Discover(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	var table Table
	for _, candidate := range tables {
		if candidate.Schema == "ed_reader_test" {
			table = candidate
		}
	}
	dir := t.TempDir()
	detector := &countingDetector{}
	a := content.Analyzer{Detector: detector, Dir: dir, MinBytes: 2048, MaxBytes: 2 * content.DefaultMaxBytes, Timeout: time.Second}
	report, err := Scan(ctx, conn, Work{Tables: []Table{table}, BatchRows: 64, PauseMS: 100, MaxSeconds: 30}, a, func(Update) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if report.Outcome != "clean" || detector.bytes != 64*len(value) || detector.files < 2 || detector.largest > 2*content.DefaultMaxBytes {
		t.Fatalf("not all data was analyzed without sampling: outcome=%s bytes=%d expected=%d chunks=%d largest=%d", report.Outcome, detector.bytes, 64*len(value), detector.files, detector.largest)
	}
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 0 {
		t.Fatalf("scratch retained: %d files, %v", len(files), err)
	}
	// A oversized cell is excluded and makes a full-read claim impossible.
	if _, err = conn.Exec(ctx, "TRUNCATE ed_reader_test.notes; INSERT INTO ed_reader_test.notes SELECT repeat('x',9000)"); err != nil {
		t.Fatal(err)
	}
	report, err = Scan(ctx, conn, Work{Tables: []Table{table}, BatchRows: 16, PauseMS: 100, MaxSeconds: 30}, a, func(Update) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if report.Outcome != "inconclusive" || report.Coverage != "partial" {
		t.Fatal("excluded cell was treated as clean")
	}
	if _, err = conn.Exec(ctx, "ALTER TABLE ed_reader_test.notes ENABLE ROW LEVEL SECURITY"); err != nil {
		t.Fatal(err)
	}
	_, err = Scan(ctx, conn, Work{Tables: []Table{table}, BatchRows: 16, PauseMS: 100, MaxSeconds: 30}, a, func(Update) error { return nil })
	if err == nil {
		t.Fatal("RLS table was treated as fully visible")
	}
}
