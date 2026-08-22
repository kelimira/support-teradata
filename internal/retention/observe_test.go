package retention

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// row builds one result row in the shape slotQuery returns. A nil entry is SQL
// NULL, which is the case this parser most needs to get right.
func row(active, restart, confirmed, status, held string) [][]byte {
	return rowCapped(active, restart, confirmed, status, held, "f")
}

func rowCapped(active, restart, confirmed, status, held, capped string) [][]byte {
	cell := func(s string) []byte {
		if s == "\x00NULL" {
			return nil
		}
		return []byte(s)
	}
	return [][]byte{cell(active), cell(restart), cell(confirmed), cell(status), cell(held), cell(capped)}
}

func monitorReturning(rows [][][]byte, err error) *Monitor {
	return &Monitor{rows: func(context.Context, string) ([][][]byte, error) { return rows, err }}
}

func TestObserveParsesARealisticRow(t *testing.T) {
	m := monitorReturning([][][]byte{
		row("t", "0/2BA06648", "0/2BA07000", "reserved", "43450368"),
	}, nil)

	o, err := m.Observe(context.Background(), "quell")
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if !o.Exists || !o.Active {
		t.Errorf("Exists=%v Active=%v, want both true", o.Exists, o.Active)
	}
	if o.RestartLSN != 0x2BA06648 {
		t.Errorf("RestartLSN = %#x, want 0x2BA06648", o.RestartLSN)
	}
	// restart_lsn and confirmed_flush_lsn are different numbers, and retention is
	// measured from the first. Reading the second would understate what the
	// database is carrying.
	if o.ConfirmedFlushLSN != 0x2BA07000 {
		t.Errorf("ConfirmedFlushLSN = %#x, want 0x2BA07000", o.ConfirmedFlushLSN)
	}
	if o.HeldBytes != 43450368 {
		t.Errorf("HeldBytes = %d, want 43450368", o.HeldBytes)
	}
	if o.Status != "reserved" {
		t.Errorf("Status = %q", o.Status)
	}
}

func TestObserveReportsAnAbsentSlotRatherThanFailing(t *testing.T) {
	o, err := monitorReturning(nil, nil).Observe(context.Background(), "gone")
	if err != nil {
		t.Fatalf("a missing slot must be a finding, not an error: %v", err)
	}
	if o.Exists {
		t.Error("Exists is true for a slot the server did not return")
	}
	if got := Assess(o, 1<<30).Level; got != Missing {
		t.Errorf("assessed as %v, want Missing", got)
	}
}

func TestObserveRefusesToGuess(t *testing.T) {
	for name, m := range map[string]*Monitor{
		"two rows for a unique key": monitorReturning([][][]byte{
			row("t", "0/1", "0/1", "reserved", "1"),
			row("f", "0/2", "0/2", "reserved", "2"),
		}, nil),
		"too few columns": monitorReturning([][][]byte{
			{[]byte("t"), []byte("0/1")},
		}, nil),
		"the old five-column shape": monitorReturning([][][]byte{
			{[]byte("t"), []byte("0/1"), []byte("0/1"), []byte("reserved"), []byte("1")},
		}, nil),
		"restart_lsn is not a position": monitorReturning([][][]byte{
			row("t", "not-a-position", "0/1", "reserved", "1"),
		}, nil),
		"confirmed_flush_lsn is not a position": monitorReturning([][][]byte{
			row("t", "0/1", "not-a-position", "reserved", "1"),
		}, nil),
		"held bytes is not a count": monitorReturning([][][]byte{
			row("t", "0/1", "0/1", "reserved", "several"),
		}, nil),
	} {
		if _, err := m.Observe(context.Background(), "quell"); err == nil {
			t.Errorf("%s: Observe returned no error; a reading it cannot parse must not "+
				"become a number", name)
		}
	}
}

// A newly created slot can have no assigned position yet. Nothing is retained in
// that state and zero is the right answer -- but it has to come from an explicit
// NULL check, not from parsing an empty string.
func TestObserveHandlesNullPositions(t *testing.T) {
	m := monitorReturning([][][]byte{
		row("f", "\x00NULL", "\x00NULL", "reserved", "\x00NULL"),
	}, nil)

	o, err := m.Observe(context.Background(), "fresh")
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if o.RestartLSN != 0 || o.ConfirmedFlushLSN != 0 || o.HeldBytes != 0 {
		t.Errorf("NULLs did not read as zero: %+v", o)
	}
	if !o.Exists {
		t.Error("a slot with NULL positions still exists")
	}
}

func TestObserveSurfacesAQueryFailure(t *testing.T) {
	boom := errors.New("connection refused")
	_, err := monitorReturning(nil, boom).Observe(context.Background(), "quell")
	if !errors.Is(err, boom) {
		t.Errorf("err = %v, want it to wrap the query failure", err)
	}
	if err != nil && !strings.Contains(err.Error(), "quell") {
		t.Errorf("the error should name the slot: %v", err)
	}
}

func TestParseLSN(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want uint64
	}{
		{"0/0", 0},
		{"0/2BA06648", 0x2BA06648},
		{"1/0", 1 << 32},
		{"ABC/DEADBEEF", 0xABC_DEADBEEF},
		{"FFFFFFFF/FFFFFFFF", 0xFFFFFFFF_FFFFFFFF},
		{" 0/16B3748 ", 0x16B3748},
	} {
		got, err := parseLSN(tc.in)
		if err != nil {
			t.Errorf("parseLSN(%q): %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("parseLSN(%q) = %#x, want %#x", tc.in, got, tc.want)
		}
	}

	for _, bad := range []string{"", "0", "0/", "/0", "zz/0", "0/zz", "0/0/0", "100000000/0"} {
		if got, err := parseLSN(bad); err == nil {
			t.Errorf("parseLSN(%q) returned %#x; a position it cannot read must not become "+
				"a number", bad, got)
		}
	}
}

// Retention passes 4 GiB routinely -- that is the magnitude this whole package
// exists for -- so a 32-bit parse breaks exactly where it matters.
func TestObserveHandlesRetentionBeyondFourGigabytes(t *testing.T) {
	m := monitorReturning([][][]byte{
		row("t", "0/1", "0/1", "reserved", "5000000000"),
	}, nil)
	obs, err := m.Observe(context.Background(), "big")
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if obs.HeldBytes != 5_000_000_000 {
		t.Errorf("HeldBytes = %d, want 5000000000", obs.HeldBytes)
	}
}

// A caller that ignores the error must not receive something that grades as
// healthy. Returning the half-built observation on a parse failure yields
// Exists=true with a plausible status, which assesses as fine.
func TestAFailedObserveNeverGradesHealthy(t *testing.T) {
	for name, m := range map[string]*Monitor{
		"unparseable restart_lsn": monitorReturning([][][]byte{
			row("t", "nonsense", "0/1", "reserved", "1"),
		}, nil),
		"unparseable confirmed_flush_lsn": monitorReturning([][][]byte{
			row("t", "0/1", "nonsense", "reserved", "1"),
		}, nil),
		"unparseable held bytes": monitorReturning([][][]byte{
			row("t", "0/1", "0/1", "reserved", "lots"),
		}, nil),
		"query failed":  monitorReturning(nil, errors.New("gone")),
		"not connected": {},
	} {
		obs, err := m.Observe(context.Background(), "quell")
		if err == nil {
			t.Errorf("%s: expected an error", name)
			continue
		}
		if obs.Exists {
			t.Errorf("%s: the observation returned alongside the error has Exists=true", name)
		}
		if got := Assess(obs, 1<<30).Level; got == Healthy {
			t.Errorf("%s: a caller ignoring the error would see %v", name, got)
		}
	}
}

func TestNilMonitorCloseIsSafe(t *testing.T) {
	var m *Monitor
	if err := m.Close(context.Background()); err != nil {
		t.Errorf("Close on a nil Monitor returned %v", err)
	}
}

// NULL, TRUE AND FALSE ARE THREE ANSWERS, and this parser used `len(cell) > 0`
// for the cap column, which can only tell two of them apart.
//
// The row helper has supported NULL from the beginning; nothing ever passed one
// for this column, in either direction. So making a NULL cap read as CAPPED
// changed no test result, while making the connector print
//
//	no cap set (max_slot_wal_keep_size = -1), so no volume will make the
//	server raise unreserved or lost by itself
//
// as a statement of fact about a server that had told us nothing.
func TestObserveDistinguishesAnUnknownServerCapFromAnUnsetOne(t *testing.T) {
	for name, tc := range map[string]struct {
		cell        string
		wantCapped  bool
		wantUnknown bool
	}{
		"the server says it is capped":     {"t", true, false},
		"the server says it is not capped": {"f", false, false},
		"the server would not say":         {"\x00NULL", false, true},
	} {
		m := monitorReturning([][][]byte{
			rowCapped("t", "0/1000", "0/1000", "reserved", "512", tc.cell),
		}, nil)

		o, err := m.Observe(context.Background(), "s")
		if err != nil {
			t.Fatalf("%s: Observe: %v", name, err)
		}
		if o.ServerCapped != tc.wantCapped {
			t.Errorf("%s: ServerCapped = %v, want %v", name, o.ServerCapped, tc.wantCapped)
		}
		if o.ServerCapUnknown != tc.wantUnknown {
			t.Errorf("%s: ServerCapUnknown = %v, want %v — unknown is not the same as "+
				"uncapped, and only one of them is a fact about the server",
				name, o.ServerCapUnknown, tc.wantUnknown)
		}
	}
}

// The same distinction for `active`, which used the same length test. It grades
// nothing today, so this pins the parse rather than a consequence: a NULL must
// not read as true.
func TestObserveDoesNotReadANullActiveFlagAsActive(t *testing.T) {
	m := monitorReturning([][][]byte{
		rowCapped("\x00NULL", "0/1000", "0/1000", "reserved", "512", "f"),
	}, nil)
	o, err := m.Observe(context.Background(), "s")
	if err != nil {
		t.Fatalf("Observe: %v", err)
	}
	if o.Active {
		t.Error("a NULL active flag read as active")
	}
}
