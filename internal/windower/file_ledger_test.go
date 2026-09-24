package windower_test

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/rules"
	"github.com/elastio/database-monitoring-agent/internal/window"
	"github.com/elastio/database-monitoring-agent/internal/windower"
)

// The agent's ledger is a File, which reports sizes from its index and
// bounds what review reads. These run the windower on one, so the path the
// agent takes is the path under test, not only the memory ledger's.

func fileWindower(t *testing.T, r *rig, sourceID, lineage string) (*windower.Windower, *ledger.File, *[]string) {
	t.Helper()
	led, err := ledger.OpenFile(filepath.Join(t.TempDir(), "ledger"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { led.Close() })
	var logged []string
	w := r.windower(sourceID, lineage)
	w.Ledger, w.Pruner = led, led
	w.Log = func(format string, args ...any) { logged = append(logged, format) }
	return w, led, &logged
}

func acceptInto(t *testing.T, led *ledger.File, envelopes ...evidence.Envelope) {
	t.Helper()
	for _, e := range envelopes {
		if _, err := led.Accept(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
}

// What the index says of a record is what decoding it says: its size, to the
// byte, as window.Size counts it, its commit time and its position, for every
// envelope of these scenarios. The windower cuts windows on the first where it
// used to decode, and no window's boundary or Bytes may move because of it.
func TestTheLedgerReportsTheCanonicalSizeOfEveryRecord(t *testing.T) {
	for _, id := range []string{"mal-01-mass-delete", "ben-12-etl-reload-later-transaction", "mal-04-truncate-several", "ben-18-purge-composite-key"} {
		envelopes, _ := scenario(t, id)
		led, err := ledger.OpenFile(filepath.Join(t.TempDir(), "ledger"))
		if err != nil {
			t.Fatal(err)
		}
		acceptInto(t, led, envelopes...)
		metas, err := led.Meta(ctx, envelopes[0].SourceID, envelopes[0].Lineage, evidence.Position{}, 0)
		if err != nil {
			t.Fatal(err)
		}
		got, err := led.Range(ctx, envelopes[0].SourceID, envelopes[0].Lineage, evidence.Position{}, envelopes[len(envelopes)-1].Commit)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(envelopes) || len(metas) != len(envelopes) {
			t.Fatalf("%s: read %d and described %d of %d", id, len(got), len(metas), len(envelopes))
		}
		for i, e := range got {
			if want := window.Size(e); metas[i].Size != want {
				t.Errorf("%s: record %d is %d bytes by the index and %d by window.Size", id, i, metas[i].Size, want)
			}
			if !metas[i].CommitTime.Equal(e.CommitTime.Time()) || metas[i].Ordinal != e.Commit.Ordinal {
				t.Errorf("%s: record %d is described as %v at %d, and is %v at %d", id, i,
					metas[i].CommitTime, metas[i].Ordinal, e.CommitTime.Time(), e.Commit.Ordinal)
			}
		}
		led.Close()
	}
}

// The late reload is explained on the agent's ledger exactly as on the memory
// one: review's budget changes nothing for a finding that fits in it.
func TestALateReloadIsExplainedOnTheFileLedger(t *testing.T) {
	envelopes, sizes := scenario(t, "ben-12-etl-reload-later-transaction")
	r := newRig(t, sizes)
	w, led, logged := fileWindower(t, r, envelopes[0].SourceID, envelopes[0].Lineage)
	for _, e := range envelopes {
		acceptInto(t, led, e)
		r.tick(w)
	}
	r.quiet = 2 * time.Minute
	r.tick(w)

	fired := false
	for _, v := range r.store.verdicts(rules.DetectorBulkDeletion) {
		fired = fired || v == rules.VerdictFinding
	}
	if !fired || len(r.store.resolved) != 1 {
		t.Errorf("fired %v, resolved %d; want a finding, then explained", fired, len(r.store.resolved))
	}
	if len(*logged) != 0 {
		t.Errorf("review skipped something it could afford: %v", *logged)
	}
}

// A finding whose evidence is more than the agent may decode at once is left
// standing, never explained, and said so once.
func TestReviewLeavesAFindingStandingWhenItsEvidenceIsOverTheBudget(t *testing.T) {
	envelopes, sizes := scenario(t, "ben-12-etl-reload-later-transaction")
	r := newRig(t, sizes)
	w, led, logged := fileWindower(t, r, envelopes[0].SourceID, envelopes[0].Lineage)
	biggest := 0
	for _, e := range envelopes {
		if n := window.Size(e); n > biggest {
			biggest = n
		}
	}
	// Room for any one transaction, and so for every window of this
	// scenario, which the corpus cuts one transaction to a window; not for
	// the finding's window and its reload together.
	w.Policy.MaxBytes = biggest + 1
	for _, e := range envelopes {
		acceptInto(t, led, e)
		r.tick(w)
	}
	r.quiet = 2 * time.Minute
	r.tick(w)
	r.tick(w)

	if len(r.store.resolved) != 0 {
		t.Errorf("a finding was explained by evidence review could not afford to read: %v", r.store.resolved)
	}
	if len(r.store.standing(time.Time{})) == 0 {
		t.Error("the finding must be left standing")
	}
	if len(*logged) != 1 || !strings.Contains((*logged)[0], "left standing") {
		t.Errorf("want the skip said once, got %q", *logged)
	}
}
