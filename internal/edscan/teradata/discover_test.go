package teradata

import (
	"strings"
	"testing"
)

func discoverRows(n int) [][]v {
	out := make([][]v, n)
	for i := range out {
		out[i] = []v{"elastio", "t" + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + strings.Repeat("y", i/26), created, altered, int64(1000 + i)}
	}
	return out
}

func TestDiscoverReadsCatalogsOnly(t *testing.T) {
	f := &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(3)...)
	f.on("DBC.UserRightsV", []string{"d", "t"}, []v{"elastio", "tta"}, []v{"ELASTIO", "All"})
	got, err := f.engine(t, Config{}).Discover(t.Context())
	if err != nil || len(got) != 3 {
		t.Fatalf("%v %v", got, err)
	}
	for _, tb := range got {
		if tb.Rows != nil || tb.Bytes < 1000 || !tb.Readable || tb.ID != tableID || tb.Schema != "elastio" {
			t.Fatalf("%+v", tb)
		}
	}
	q := strings.ToUpper(strings.Join(f.statements(), "\n"))
	if strings.Contains(q, "COUNT(") || strings.Contains(q, "ANALYZE") || strings.Contains(q, "COLLECT") {
		t.Fatal("discovery must not count or collect statistics")
	}
	disc := f.stmt("FROM DBC.TablesV t")
	for _, w := range []string{"TableKind IN ('T','O')", "SUM(CurrentPerm)", "GROUP BY 1,2", "TOP 5001", "NOT IN ('DBC'"} {
		if !strings.Contains(disc, w) {
			t.Errorf("discovery SQL lacks %q:\n%s", w, disc)
		}
	}
	if strings.Count(disc, "NOT IN (") != 2 {
		t.Error("the system filter must apply inside the size subquery and outside")
	}
}

func TestDiscoverIncludesSystemDatabasesOnRequest(t *testing.T) {
	f := &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(1)...)
	if _, err := f.engine(t, Config{IncludeSystem: true}).Discover(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(f.stmt("FROM DBC.TablesV t"), "NOT IN") {
		t.Fatal("system databases were still excluded")
	}
}

func TestDiscoverLimitIs5000(t *testing.T) {
	f := &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(5001)...)
	if _, err := f.engine(t, Config{}).Discover(t.Context()); err == nil || !strings.Contains(err.Error(), "more than 5000 tables") {
		t.Fatalf("%v", err)
	}
	f = &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(5000)...)
	if got, err := f.engine(t, Config{}).Discover(t.Context()); err != nil || len(got) != 5000 {
		t.Fatalf("%d %v", len(got), err)
	}
}

func TestUnreadableRightsFailClosed(t *testing.T) {
	f := &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(2)...)
	f.fail("DBC.UserRightsV", tdErr(3523))
	got, err := f.engine(t, Config{}).Discover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range got {
		if tb.Readable {
			t.Fatal("a table was marked readable although the rights lookup failed")
		}
	}
	f = &fakeDB{}
	f.on("FROM DBC.TablesV t", []string{"d", "t", "c", "a", "p"}, discoverRows(1)...)
	got, _ = f.engine(t, Config{}).Discover(t.Context()) // no grant row at all
	if got[0].Readable {
		t.Fatal("no grant, yet readable")
	}
}
