package coverage_test

import (
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/coverage"
	"github.com/elastio/database-monitoring-agent/internal/retention"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

var update = flag.Bool("update", false, "rewrite the golden finding")

var (
	subject = coverage.Subject{SourceID: "db-prod-01", Name: "ledger-prod", Slot: "elastio_monitor", Lineage: "7298431-1"}
	at      = time.Date(2026, 9, 20, 12, 0, 0, 0, time.UTC)
)

func TestALostSlotIsAGap(t *testing.T) {
	obs := retention.Observation{Slot: subject.Slot, Exists: true, Status: "lost", ConfirmedFlushLSN: 0xA4D18C00}
	f, ok := coverage.Gap(obs, subject, at, "0/A4D18D08")
	if !ok {
		t.Fatal("a lost slot is a gap")
	}

	if f.Detector != rules.DetectorCoverageGap {
		t.Errorf("detector = %s", f.Detector)
	}
	if f.Verdict != rules.VerdictUndecidable {
		t.Errorf("verdict = %s: a gap is never a clean verdict and never a detection", f.Verdict)
	}
	if f.Severity != rules.SeverityNone {
		t.Errorf("severity = %s", f.Severity)
	}
	if f.Coverage == nil {
		t.Fatal("no coverage record")
	}
	if f.Coverage.Reason != coverage.ReasonLost {
		t.Errorf("reason = %s", f.Coverage.Reason)
	}
	if f.Coverage.LastAccepted != "0/A4D18D08" {
		t.Errorf("last accepted = %s: the boundary is what the ledger holds", f.Coverage.LastAccepted)
	}
	if f.Coverage.ServerConfirmed != "0/A4D18C00" {
		t.Errorf("server confirmed = %s: the server's position is carried beside it, not in place of it", f.Coverage.ServerConfirmed)
	}
	if !strings.Contains(f.Explanation, "ledger-prod") {
		t.Error("the explanation does not name the database")
	}
	if !strings.Contains(f.Explanation, "Silence from this database is not evidence that nothing happened") {
		t.Error("the explanation does not say what silence means")
	}
	if strings.Contains(f.Explanation, "Quell") {
		t.Error("the explanation names an internal component")
	}
	if f.FindingID == "" {
		t.Error("finding has no id")
	}

	path := filepath.Join("testdata", "findings", "coverage-gap-lost-slot.json")
	actual, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	actual = append(actual, '\n')
	if *update {
		if err := os.WriteFile(path, actual, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("missing golden; run with -update: %v", err)
	}
	var x, y any
	if err := json.Unmarshal(want, &x); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(actual, &y); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(x, y) {
		t.Errorf("finding differs from %s:\n%s", path, actual)
	}
}

func TestAMissingSlotIsAGapWithNoServerPosition(t *testing.T) {
	f, ok := coverage.Gap(retention.Observation{Slot: subject.Slot, Exists: false}, subject, at, "")
	if !ok {
		t.Fatal("a missing slot is a gap")
	}
	if f.Coverage.Reason != coverage.ReasonMissing {
		t.Errorf("reason = %s", f.Coverage.Reason)
	}
	if f.Coverage.ServerConfirmed != "" {
		t.Errorf("server confirmed = %q for a slot that does not exist", f.Coverage.ServerConfirmed)
	}
	if !strings.Contains(f.Explanation, "No evidence is held") {
		t.Error("with nothing in the ledger no boundary may be claimed")
	}
}

// A slot holding a great deal of write-ahead log is a cost, not a gap.
func TestAHealthySlotIsNotAGap(t *testing.T) {
	for _, status := range []string{"reserved", "extended", "unreserved"} {
		obs := retention.Observation{Slot: subject.Slot, Exists: true, Active: true, Status: status, HeldBytes: 1 << 40}
		if _, ok := coverage.Gap(obs, subject, at, "0/1"); ok {
			t.Errorf("wal_status %q reported as a gap", status)
		}
	}
}

// Two gaps on one database must not collapse into one finding: a new blind
// period after recovery is a new fact.
func TestTheMomentAndTheBoundaryAreInTheIdentity(t *testing.T) {
	obs := retention.Observation{Slot: subject.Slot, Exists: true, Status: "lost"}
	first, _ := coverage.Gap(obs, subject, at, "0/10")
	later, _ := coverage.Gap(obs, subject, at.Add(time.Hour), "0/10")
	moved, _ := coverage.Gap(obs, subject, at, "0/20")
	if first.FindingID == later.FindingID {
		t.Error("an hour later, the same id")
	}
	if first.FindingID == moved.FindingID {
		t.Error("a different boundary, the same id")
	}
}
