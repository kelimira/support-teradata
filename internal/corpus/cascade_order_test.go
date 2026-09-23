package corpus_test

import (
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/corpus"
)

// The erasure fixtures encode an APPLICATION-issued cascade: children first,
// parent last. That is a real shape — an ORM walking its own dependency graph —
// but it is not what a database-enforced ON DELETE CASCADE produces. Measured on
// PostgreSQL 15, the database emits the parent FIRST.
//
// helpers.go documents which of the two shapes the fixture carries. A comment is
// a claim, and an untested claim drifts: the previous comment asserted the
// database-enforced shape for four months. This test makes the fixture's actual
// ordering mechanically checked, so changing it forces the comment to be revisited.
func TestErasureFixturesEncodeTheApplicationIssuedCascadeOrder(t *testing.T) {
	const parent = "crm.accounts"

	for _, s := range corpus.All() {
		if !strings.Contains(s.ID, "erasure") && !strings.Contains(s.ID, "10a") {
			continue
		}
		envelopes := s.Build().Envelopes()
		if len(envelopes) == 0 {
			t.Fatalf("%s built no transactions", s.ID)
		}

		var order []string
		seen := map[string]bool{}
		for _, e := range envelopes {
			for _, c := range e.Changes {
				rel := c.Schema + "." + c.Table
				if !seen[rel] {
					seen[rel] = true
					order = append(order, rel)
				}
			}
		}
		if len(order) < 2 {
			t.Fatalf("%s touched %d relations; the cascade ordering is not exercised", s.ID, len(order))
		}
		if !seen[parent] {
			t.Fatalf("%s never touches %s, so it is not the cascade this test describes", s.ID, parent)
		}

		if got := order[len(order)-1]; got != parent {
			t.Errorf("%s deletes %s last, expected the parent %s.\n"+
				"If the fixture now encodes the DATABASE-enforced cascade (parent first), the comment on\n"+
				"erasureRelations in helpers.go must be updated to match — see #46.\norder: %v",
				s.ID, got, parent, order)
		}
		if order[0] == parent {
			t.Errorf("%s deletes the parent %s FIRST, which is the database-enforced shape, "+
				"but helpers.go documents the application-issued shape.\norder: %v", s.ID, parent, order)
		}
	}
}
