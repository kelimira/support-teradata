package teradata

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

// These run against a real Teradata system, read-only on existing data:
//
//	ELASTIO_DBMON_TEST_TERADATA_URL='teradata://user:pass@host:1025/?sslmode=disable' go test ./internal/edscan/teradata -run Live -v
//
// They stand in for the ED sidecar with entropyDetector, so what they prove is
// the Teradata read path and the verdict plumbing, not the detector itself.
func liveEngine(t *testing.T) (*Engine, Config) {
	t.Helper()
	raw := os.Getenv("ELASTIO_DBMON_TEST_TERADATA_URL")
	if raw == "" {
		t.Skip("ELASTIO_DBMON_TEST_TERADATA_URL is not set; this test needs a Teradata system")
	}
	cfg, err := ParseURL(raw)
	if err != nil {
		t.Fatal(err)
	}
	e, err := Connect(t.Context(), cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close(context.Background()) })
	return e, cfg
}

// entropyDetector says ENCRYPTED above 7.5 bits per byte and CORRUPT for a gzip stream that does not finish.
type entropyDetector struct{}

func (entropyDetector) AnalyzeFile(_ context.Context, path string, p ed.Parameters) (ed.Result, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return ed.Result{}, err
	}
	if p.EnableCorruptionDetection {
		if len(b) > 2 && b[0] == 0x1f && b[1] == 0x8b {
			if z, e := gzip.NewReader(bytes.NewReader(b)); e == nil {
				if _, e = io.Copy(io.Discard, z); e != nil {
					return ed.Result{Classification: ed.Corrupt}, nil
				}
			}
		}
		return ed.Result{Classification: ed.Inconclusive}, nil
	}
	var freq [256]float64
	for _, c := range b {
		freq[c]++
	}
	h := 0.0
	for _, n := range freq {
		if n > 0 {
			p := n / float64(len(b))
			h -= p * math.Log2(p)
		}
	}
	if h > 7.5 {
		return ed.Result{Classification: ed.Encrypted}, nil
	}
	return ed.Result{Classification: ed.NotEncrypted}, nil
}

func liveScan(t *testing.T, e *Engine, typ string, tables []edscan.Table) edscan.Report {
	t.Helper()
	a := content.Analyzer{Detector: entropyDetector{}, Dir: t.TempDir(), MinBytes: 2048, MaxBytes: 2 * content.DefaultMaxBytes, Timeout: 5 * time.Second}
	r, err := edscan.Scan(t.Context(), e, edscan.Work{ScanType: typ, Tables: tables, BatchRows: 64, MaxSeconds: 120}, a, func(edscan.Update) error { return nil })
	if err != nil {
		t.Fatalf("scan: %v", err)
	}
	return r
}

func TestLiveTeradataDiscover(t *testing.T) {
	e, _ := liveEngine(t)
	tables, err := e.Discover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, tb := range tables {
		if strings.EqualFold(tb.Schema, "elastio") {
			seen++
			if tb.Bytes <= 0 || !tb.Readable || tb.Rows != nil || !strings.Contains(tb.ID, ".") {
				t.Errorf("%+v", tb)
			}
		}
		if strings.EqualFold(tb.Schema, "DBC") {
			t.Errorf("system database listed: %+v", tb)
		}
	}
	if seen == 0 {
		t.Skip("no elastio database on this system")
	}
	t.Logf("discovered %d tables, %d in elastio", len(tables), seen)
}

func TestLiveTeradataScan(t *testing.T) {
	e, _ := liveEngine(t)
	tables, err := e.Discover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var mine []edscan.Table
	for _, tb := range tables {
		if strings.EqualFold(tb.Schema, "elastio") {
			mine = append(mine, tb)
		}
	}
	if len(mine) == 0 {
		t.Skip("no elastio database on this system")
	}
	for _, typ := range []string{"encryption", "corruption"} {
		r := liveScan(t, e, typ, mine)
		if r.Consistency != "per_table" || r.SnapshotAt != nil || len(r.Tables) != len(mine) {
			t.Fatalf("%s: %+v", typ, r)
		}
		if typ == "corruption" && r.Outcome == "clean" {
			t.Fatal("a corruption scan must never be clean")
		}
		for _, tr := range r.Tables {
			t.Logf("%s %s.%s rows=%d bytes=%d outcome=%s %s", typ, tr.Schema, tr.Name, tr.RowsScanned, tr.BytesScanned, tr.Outcome, tr.Detail)
		}
	}
}

// The positive and negative controls live in a scratch database the test creates and drops.
func TestLiveTeradataControls(t *testing.T) {
	e, _ := liveEngine(t)
	const scratch = "elastio_edscan_test"
	ctx := context.Background()
	admin := func(q string) error { _, err := e.db.ExecContext(ctx, q); return err } // test setup only; scans never use this path
	_ = admin("DELETE DATABASE " + scratch)
	_ = admin("DROP DATABASE " + scratch)
	if err := admin("CREATE DATABASE " + scratch + " FROM dbc AS PERM=50000000"); err != nil {
		t.Skipf("cannot create the scratch database: %v", err)
	}
	t.Cleanup(func() { _ = admin("DELETE DATABASE " + scratch); _ = admin("DROP DATABASE " + scratch) })
	for _, q := range []string{
		"CREATE TABLE " + scratch + ".rnd(i INTEGER, b VARBYTE(8000), t VARCHAR(8000)) PRIMARY INDEX(i)",
		"CREATE TABLE " + scratch + ".big(i INTEGER, t VARCHAR(20000)) PRIMARY INDEX(i)",
		"CREATE TABLE " + scratch + ".lob(i INTEGER, c CLOB, b BLOB) PRIMARY INDEX(i)",
		"CREATE TABLE " + scratch + ".nums(i INTEGER, d DATE) PRIMARY INDEX(i)",
	} {
		if err := admin(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	insert := func(q string, args ...any) {
		t.Helper()
		if _, err := e.db.ExecContext(ctx, q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	prose := strings.Repeat("the quick brown fox jumps over the lazy dog; ", 20)
	var bad bytes.Buffer
	z := gzip.NewWriter(&bad)
	_, _ = z.Write([]byte(strings.Repeat("compressible text ", 500)))
	_ = z.Close()
	truncated := bad.Bytes()[:bad.Len()-8]
	for i := 0; i < 40; i++ {
		buf := make([]byte, 4000)
		if _, err := rand.Read(buf); err != nil {
			t.Fatal(err)
		}
		insert("INSERT INTO "+scratch+".rnd VALUES(?,?,?)", i, buf, prose)
	}
	insert("INSERT INTO "+scratch+".big VALUES(1,?)", strings.Repeat("x", 9000))
	insert("INSERT INTO " + scratch + ".nums VALUES(1, DATE '2026-01-01')")
	// The driver cannot bind LOB parameters, so test setup writes them as literals.
	insert("INSERT INTO " + scratch + ".lob VALUES(1, '" + prose + "', CAST('" + hex.EncodeToString(truncated) + "'XB AS BLOB))")

	tables, err := e.Discover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]edscan.Table{}
	for _, tb := range tables {
		if strings.EqualFold(tb.Schema, scratch) {
			by[tb.Name] = tb
		}
	}
	if len(by) != 4 {
		t.Fatalf("expected the 4 scratch tables, found %v", by)
	}
	one := func(name, typ string) edscan.TableResult {
		return liveScan(t, e, typ, []edscan.Table{by[name]}).Tables[0]
	}
	if r := one("rnd", "encryption"); r.Outcome != "detected" || !strings.Contains(r.Detail, "column b") {
		t.Errorf("random bytes: %+v", r)
	}
	if r := one("big", "encryption"); r.Outcome != "inconclusive" || !strings.Contains(r.Detail, "Oversized") {
		t.Errorf("oversized: %+v", r)
	}
	if r := one("nums", "encryption"); r.Outcome != "clean" || r.RowsScanned != 0 || !strings.Contains(r.Detail, "No character or byte columns") {
		t.Errorf("numbers only: %+v", r)
	}
	if r := one("lob", "corruption"); r.Outcome != "detected" {
		t.Errorf("truncated gzip BLOB: %+v", r)
	}
	// Identity: altering the table after discovery must stop the scan before any row is read.
	insert("ALTER TABLE " + scratch + ".nums ADD extra INTEGER")
	if _, err = edscan.Scan(t.Context(), e, edscan.Work{Tables: []edscan.Table{by["nums"]}, BatchRows: 16, MaxSeconds: 30}, content.Analyzer{Detector: entropyDetector{}, Dir: t.TempDir(), MinBytes: 2048, Timeout: time.Second}, func(edscan.Update) error { return nil }); err == nil || !strings.Contains(err.Error(), "table changed since discovery") {
		t.Errorf("altered table: %v", err)
	}
}
