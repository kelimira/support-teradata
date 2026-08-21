package boundary_test

import (
	"math/rand"
	"testing"

	"github.com/kelimira/quell/internal/boundary"
	"github.com/kelimira/quell/internal/corpus"
	"github.com/kelimira/quell/internal/evidence"
)

// A boundary is an INDEX INTO A SEQUENCE, so an estimator that does not
// establish the sequence reports a position in whatever order its caller
// happened to have.
//
// Neither shipped estimator sorted, and both were order-dependent: on a shuffled
// replay FirstDestructive returned 1 instead of 0 on mix-02, and threshold-20
// returned 32 instead of 134. internal/features has sorted since a permutation
// test caught the same class there -- "a shuffled replay reported a negative
// span, silently" -- and this package had neither the sort nor the test.
//
// Delivery order is not hypothetical: a source that reconnects, or any future
// concurrent decode, can hand over out of order. The ledger is idempotent
// precisely because redelivery happens.
func TestEstimatesDoNotDependOnDeliveryOrder(t *testing.T) {
	estimators := []boundary.Estimator{
		boundary.FirstDestructive{},
		boundary.FirstThresholdCrossing{Threshold: 20},
		boundary.FirstThresholdCrossing{Threshold: 2000},
	}

	for _, sc := range corpus.All() {
		envs := sc.Build().Envelopes()
		if len(envs) < 2 {
			continue
		}

		for _, est := range estimators {
			want, wantOK := est.Estimate(envs)

			// Several shuffles, deterministically seeded so a failure is
			// reproducible rather than a story about one unlucky run.
			for seed := int64(1); seed <= 5; seed++ {
				shuffled := append([]evidence.Envelope(nil), envs...)
				r := rand.New(rand.NewSource(seed))
				r.Shuffle(len(shuffled), func(i, j int) {
					shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
				})

				got, gotOK := est.Estimate(shuffled)
				if gotOK != wantOK || got != want {
					t.Errorf("%s on %s: in recorded order %d/%v, shuffled (seed %d) %d/%v. "+
						"A boundary that moves when delivery order changes is a position in "+
						"the caller's slice, not in the transaction history",
						est.Name(), sc.ID, want, wantOK, seed, got, gotOK)
					break
				}
			}
		}
	}
}
