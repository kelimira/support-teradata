package windower

import (
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/protocol"
)

func at(ordinal uint64) evidence.Envelope {
	return evidence.Envelope{Commit: evidence.Position{Ordinal: ordinal}}
}

// Measured on UAT: after the agent's task was replaced, its ledger began after
// a standing finding's window. Review then judged only what followed -- a
// delete and a refill of the same table -- and marked the earlier deletion
// explained by activity that had nothing to do with it.
func TestReviewNeverExplainsAFindingWhoseEvidenceIsGone(t *testing.T) {
	f := protocol.UnderReview{From: evidence.Position{Ordinal: 100}, To: evidence.Position{Ordinal: 110}}
	now := at(300).Commit

	if _, _, whole := splitForReview([]evidence.Envelope{at(200), at(250), at(300)}, f, now); whole {
		t.Error("the ledger holds nothing of the finding's window, yet review would go ahead")
	}
	if _, _, whole := splitForReview(nil, f, now); whole {
		t.Error("an empty ledger is not a window with nothing in it")
	}
	if _, _, whole := splitForReview([]evidence.Envelope{at(105), at(200)}, f, now); whole {
		t.Error("the window's last transaction is missing, so the window is not whole")
	}

	original, later, whole := splitForReview([]evidence.Envelope{at(105), at(110), at(200), at(301)}, f, now)
	if !whole {
		t.Fatal("the whole window is in the ledger")
	}
	if len(original) != 2 || len(later) != 1 {
		t.Errorf("original %d, later %d; want 2 and 1 (nothing after now)", len(original), len(later))
	}
}
