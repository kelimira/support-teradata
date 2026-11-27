package teradata

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/edscan"
)

const (
	created = "2026-11-21 22:34:21"
	altered = "2026-11-22 01:02:03"
)

var tableID, _ = identity(created, altered)

type v = driver.Value

func ids() [][]v { return [][]v{{created, altered}} }

// table scripts the catalog answers for elastio.t with the given column plan.
func table(cols ...[]v) *fakeDB {
	f := &fakeDB{}
	f.on("TableKind IN ('T','O')", []string{"c", "a"}, ids()...)
	f.on("ConstraintId IS NOT NULL", []string{"n"}, []v{"0"})
	f.on("ORDER BY ColumnId", []string{"n", "t"}, cols...)
	return f
}

type verdict struct{ c ed.Classification }

func (d verdict) AnalyzeFile(context.Context, string, ed.Parameters) (ed.Result, error) {
	return ed.Result{Classification: d.c}, nil
}

func runScan(t *testing.T, e *Engine, typ string, c ed.Classification) (edscan.Report, error) {
	t.Helper()
	a := content.Analyzer{Detector: verdict{c}, Dir: t.TempDir(), MinBytes: 2048, MaxBytes: 2 * content.DefaultMaxBytes, Timeout: time.Second}
	w := edscan.Work{ScanType: typ, Tables: []edscan.Table{{ID: tableID, Schema: "elastio", Name: "t"}}, BatchRows: 16, MaxSeconds: 30}
	return edscan.Scan(t.Context(), e, w, a, func(edscan.Update) error { return nil })
}

func rows(n int, mk func(i int) []v) [][]v {
	out := make([][]v, n)
	for i := range out {
		out[i] = mk(i)
	}
	return out
}

func TestScanReadsTextAndSkipsNumbers(t *testing.T) {
	f := table([]v{"id", "I "}, []v{"note", "CV"}, []v{"made", "TS"})
	f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b"}, rows(40, func(int) []v { return []v{strings.Repeat("x", 100), int8(0)} })...)
	e := f.engine(t, Config{})
	r, err := runScan(t, e, "encryption", ed.NotEncrypted)
	if err != nil {
		t.Fatal(err)
	}
	tr := r.Tables[0]
	if r.Outcome != "clean" || r.Consistency != "per_table" || r.SnapshotAt != nil || tr.RowsScanned != 40 || !strings.Contains(tr.Detail, "id, made") {
		t.Fatalf("%+v", r)
	}
	q := f.stmt("LOCKING ROW")
	if !strings.Contains(q, `FROM "elastio"."t"`) || strings.Contains(q, `"id"`) || strings.Contains(q, `"made"`) || !strings.HasPrefix(q, "LOCKING ROW FOR ACCESS NOWAIT SELECT") {
		t.Fatalf("select: %s", q)
	}
}

func TestBinaryCellsArriveAsHex(t *testing.T) {
	f := table([]v{"b", "BV"})
	f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b"}, []v{[]byte{0xde, 0xad, 0xbe, 0xef}, int8(0)}, []v{nil, int8(0)})
	e := f.engine(t, Config{})
	s, _ := e.Open(t.Context(), edscan.Work{})
	rd, err := s.Table(t.Context(), edscan.Table{ID: tableID, Schema: "elastio", Name: "t"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := rd.Next(t.Context(), 16)
	if err != nil || len(got) != 2 || !rd.Columns()[0].Binary || *got[0][0].Value != `\xdeadbeef` || got[1][0].Value != nil {
		t.Fatalf("%v %+v", err, got)
	}
	if more, _ := rd.Next(t.Context(), 16); len(more) != 0 {
		t.Fatal("expected end of table")
	}
	_ = rd.Close(t.Context())
	if !strings.Contains(strings.Join(f.statements(), "\n"), "BYTES(") {
		t.Fatal("binary column was not size guarded with BYTES")
	}
}

func TestCorruptionScanNeverReturnsClean(t *testing.T) {
	mk := func() *fakeDB {
		f := table([]v{"b", "BV"})
		f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b"}, []v{[]byte("hello"), int8(0)})
		return f
	}
	r, err := runScan(t, mk().engine(t, Config{}), "corruption", ed.NotEncrypted)
	if err != nil || r.Outcome != "inconclusive" {
		t.Fatalf("%+v %v", r, err)
	}
	r, err = runScan(t, mk().engine(t, Config{}), "corruption", ed.Corrupt)
	if err != nil || r.Outcome != "detected" {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestOversizedCellIsInconclusiveAndGuardedInSQL(t *testing.T) {
	f := table([]v{"note", "CV"})
	f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b"}, []v{nil, int8(1)})
	r, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
	if err != nil || r.Outcome != "inconclusive" || r.Coverage != "partial" || !strings.Contains(r.Tables[0].Detail, "Oversized values were excluded to bound resource use.") {
		t.Fatalf("%+v %v", r, err)
	}
	if q := strings.Join(f.statements(), "\n"); !strings.Contains(q, `CASE WHEN CHARACTER_LENGTH("note") <= 8192 THEN "note" END`) {
		t.Fatalf("no SQL size guard: %s", q)
	}
}

func TestJSONAndXMLCannotBeGuardedSoTheyAreNeverRead(t *testing.T) {
	f := table([]v{"j", "JN"}, []v{"x", "XM"})
	f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b", "c", "d"}, []v{nil, int8(1), nil, int8(1)})
	r, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
	if err != nil || r.Outcome != "inconclusive" {
		t.Fatalf("%+v %v", r, err)
	}
	for _, q := range f.statements() {
		if strings.Contains(q, `"j"`) || strings.Contains(q, `"x"`) {
			t.Fatalf("an unguardable column was selected: %s", q)
		}
	}
}

func TestTableWithoutScannableColumnsIsCleanAndReadsNothing(t *testing.T) {
	f := table([]v{"id", "I "}, []v{"d", "DA"})
	r, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
	if err != nil || r.Outcome != "clean" || r.Tables[0].RowsScanned != 0 || !strings.Contains(r.Tables[0].Detail, "No character or byte columns") {
		t.Fatalf("%+v %v", r, err)
	}
	for _, q := range f.statements() {
		if strings.HasPrefix(q, "LOCKING") {
			t.Fatal("a table with nothing to read was read")
		}
	}
}

func TestMoreThan64ScannableColumnsIsRefused(t *testing.T) {
	var cols [][]v
	for i := 0; i < 65; i++ {
		cols = append(cols, []v{"c" + strings.Repeat("x", i), "CV"})
	}
	_, err := runScan(t, table(cols...).engine(t, Config{}), "encryption", ed.NotEncrypted)
	if err == nil || !strings.Contains(err.Error(), "table column count is outside bounded scan limits") {
		t.Fatal(err)
	}
}

func TestIdentityMismatchReadsNothing(t *testing.T) {
	for name, f := range map[string]*fakeDB{
		"altered": func() *fakeDB {
			f := &fakeDB{}
			f.on("TableKind IN ('T','O')", []string{"c", "a"}, []v{created, "2026-12-01 00:00:00"})
			return f
		}(),
		"dropped": func() *fakeDB { f := &fakeDB{}; f.on("TableKind IN ('T','O')", []string{"c", "a"}); return f }(),
	} {
		_, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
		if err == nil || err.Error() != "table changed since discovery; discover tables again" {
			t.Errorf("%s: %v", name, err)
		}
		for _, q := range f.statements() {
			if strings.HasPrefix(q, "LOCKING") {
				t.Errorf("%s: table was read", name)
			}
		}
	}
}

func TestRowLevelSecurityAndFailedLookupAreRefused(t *testing.T) {
	f := table([]v{"n", "CV"})
	f.scripts[1] = script{match: "ConstraintId IS NOT NULL", cols: []string{"n"}, rows: [][]v{{"1"}}}
	_, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
	want := "row-level security is enabled; full table visibility cannot be certified"
	if err == nil || err.Error() != want {
		t.Fatalf("RLS: %v", err)
	}
	f = table([]v{"n", "CV"})
	f.scripts[1] = script{match: "ConstraintId IS NOT NULL", err: errors.New("lookup failed")}
	if _, err = runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted); err == nil || err.Error() != want {
		t.Fatalf("failed lookup: %v", err)
	}
}

func TestErrorsMapToSafeMessages(t *testing.T) {
	cases := map[uint16]string{7423: "table is locked; retry later", 3523: "access denied for this login", 2646: "database error during scan (Teradata error 2646)"}
	for code, want := range cases {
		f := table([]v{"n", "CV"})
		f.fail("LOCKING ROW FOR ACCESS NOWAIT SELECT", tdErr(code))
		r, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
		if err == nil || err.Error() != want || r.Outcome != "inconclusive" || r.Coverage != "partial" {
			t.Errorf("%d: %v %+v", code, err, r)
		}
		if strings.Contains(err.Error(), "dbc:dbc") {
			t.Errorf("%d leaks driver text", code)
		}
	}
}

func TestDriverPanicBecomesAnError(t *testing.T) {
	f := table([]v{"n", "CV"})
	f.scripts = append(f.scripts, script{match: "LOCKING ROW FOR ACCESS NOWAIT SELECT", panic: true})
	_, err := runScan(t, f.engine(t, Config{}), "encryption", ed.NotEncrypted)
	if err == nil || !strings.Contains(err.Error(), "driver failure") {
		t.Fatal(err)
	}
}

func TestHostileNamesAreQuotedAndBoundValuesNeverReachSQL(t *testing.T) {
	f := table([]v{`we"ird; --`, "CV"})
	e := f.engine(t, Config{})
	s, _ := e.Open(t.Context(), edscan.Work{})
	_, err := s.Table(t.Context(), edscan.Table{ID: tableID, Schema: `d"b; DROP`, Name: "t x"})
	if err != nil {
		t.Fatal(err)
	}
	q := f.stmt("LOCKING ROW")
	if !strings.Contains(q, `FROM "d""b; DROP"."t x"`) || !strings.Contains(q, `"we""ird; --"`) {
		t.Fatal(q)
	}
	for _, st := range f.statements() {
		if strings.Contains(st, "DROP") && !strings.HasPrefix(st, "LOCKING") {
			t.Fatalf("a value reached SQL text: %s", st)
		}
	}
	if _, err = s.Table(t.Context(), edscan.Table{Schema: strings.Repeat("a", 129), Name: "t"}); err == nil {
		t.Fatal("129 character name accepted")
	}
	if _, err = s.Table(t.Context(), edscan.Table{Schema: "a\x00b", Name: "t"}); err == nil {
		t.Fatal("NUL name accepted")
	}
}

func TestCancelStopsTheReadAndReleasesTheResponse(t *testing.T) {
	f := table([]v{"n", "CV"})
	f.on("LOCKING ROW FOR ACCESS NOWAIT SELECT", []string{"a", "b"}, rows(100, func(int) []v { return []v{"x", int8(0)} })...)
	e := f.engine(t, Config{})
	s, _ := e.Open(t.Context(), edscan.Work{})
	rd, err := s.Table(t.Context(), edscan.Table{ID: tableID, Schema: "elastio", Name: "t"})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := rd.Next(t.Context(), 16); len(got) != 16 {
		t.Fatalf("batch of %d", len(got))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = rd.Next(ctx, 16); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled read returned %v", err)
	}
	s.Abort()
	s.Abort() // safe to repeat
}
