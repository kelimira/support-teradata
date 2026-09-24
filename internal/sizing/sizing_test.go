package sizing

import "testing"

// The presets the product offers each hold more than the one below, and the
// smallest is the budget TransactionPercent's justification quotes.
func TestThePresetsAreOrdered(t *testing.T) {
	for i, mib := range PresetMiB {
		if i > 0 && TaskBudget(mib) <= TaskBudget(PresetMiB[i-1]) {
			t.Errorf("%d MiB holds no more than %d MiB", mib, PresetMiB[i-1])
		}
	}
	if got := TaskBudget(512); got < 120<<20 || got > 125<<20 {
		t.Errorf("a 512 MiB task's budget is %d; the justification in TransactionPercent quotes 123 MiB", got)
	}
}

// The recommendation is the smallest preset whose budget holds the
// transaction with headroom, never one that would not, and past the presets
// the smallest multiple of 1024 MiB that would.
func TestRecommendIsTheSmallestThatHolds(t *testing.T) {
	for _, held := range []int64{1, 50 << 20, 98 << 20, 99 << 20, 200 << 20, 446 << 20, 1 << 30, 3 << 30, 64 << 30} {
		got := Recommend(held)
		if TaskBudget(got) < held/100*HeadroomPercent {
			t.Errorf("%d MiB does not hold %d bytes with headroom", got, held)
		}
		preset := false
		for _, p := range PresetMiB {
			preset = preset || p == got
		}
		switch {
		case preset:
			for _, p := range PresetMiB {
				if p < got && TaskBudget(p) >= held/100*HeadroomPercent {
					t.Errorf("%d MiB would have held %d bytes, and %d was recommended", p, held, got)
				}
			}
		case got%1024 != 0 || got <= PresetMiB[len(PresetMiB)-1]:
			t.Errorf("%d MiB for %d bytes is neither a preset nor a multiple of 1024 past them", got, held)
		case TaskBudget(got-1024) >= held/100*HeadroomPercent:
			t.Errorf("%d MiB would have held %d bytes, and %d was recommended", got-1024, held, got)
		}
	}
	// A million-row DELETE, as the bench measured it: 446 MiB held needs
	// xlarge, and nothing in between is offered.
	if got := Recommend(446 << 20); got != 4096 {
		t.Errorf("446 MiB held recommends %d, want the 4096 MiB preset", got)
	}
	if got := Recommend(64 << 30); got <= MaxTaskMiB {
		t.Errorf("a 64 GiB transaction recommends %d MiB, which cannot hold it", got)
	}
}
