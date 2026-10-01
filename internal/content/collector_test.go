package content

import (
	"fmt"
	"strings"
	"testing"
)

var memo = Column{"qw.invoices", "memo"}

func observe(c *Collector, commit uint64, vals ...string) {
	for _, v := range vals {
		c.Observe(map[Column]string{memo: v})
	}
	c.Commit(commit)
}

// Values belong to the transaction whose commit follows them, and a window
// takes only what its own commits hold.
func TestAWindowTakesOnlyItsOwnCommits(t *testing.T) {
	c := NewCollector(1<<20, 1<<20)
	observe(c, 10, "a", "b")
	observe(c, 20, "c")
	got, thinned := c.Take(10)
	if strings.Join(got[memo], ",") != "a,b" || thinned[memo] {
		t.Fatalf("through 10: %v (thinned %v)", got[memo], thinned[memo])
	}
	got, _ = c.Take(20)
	if strings.Join(got[memo], ",") != "c" {
		t.Fatalf("through 20: %v", got[memo])
	}
	if c.Held() != 0 {
		t.Errorf("%d bytes still held after every window closed", c.Held())
	}
}

// A transaction redelivered after a restart is recognised by its commit and
// kept once: duplicate delivery is expected, duplicate evidence is a defect.
func TestARedeliveredTransactionIsKeptOnce(t *testing.T) {
	c := NewCollector(1<<20, 1<<20)
	observe(c, 10, "a")
	observe(c, 10, "a")
	got, _ := c.Take(10)
	if len(got[memo]) != 1 {
		t.Fatalf("a transaction delivered twice was kept %d times", len(got[memo]))
	}
}

// A transaction the stream never committed here -- it ended mid-way -- leaves
// nothing behind to be filed under the next commit.
func TestAnUncommittedTransactionIsDiscarded(t *testing.T) {
	c := NewCollector(1<<20, 1<<20)
	c.Observe(map[Column]string{memo: "torn"})
	c.Discard()
	observe(c, 10, "whole")
	got, _ := c.Take(10)
	if strings.Join(got[memo], ",") != "whole" {
		t.Fatalf("got %v", got[memo])
	}
}

// BOUNDED, and still spread across the window. A column past its budget is
// thinned to every other value, never truncated to its first ones -- an
// attacker who leaves the first rows alone must not hide behind them -- and
// the column is then marked as a sample.
func TestAColumnPastItsBudgetIsThinnedAcrossTheWholeWindow(t *testing.T) {
	const n = 10_000
	c := NewCollector(4096, 1<<20)
	for i := 0; i < n; i++ {
		observe(c, uint64(i+1), fmt.Sprintf("%08d", i))
	}
	got, thinned := c.Take(n)
	vals := got[memo]
	if bytes := len(strings.Join(vals, "")); bytes > 4096 {
		t.Fatalf("held %d bytes of a 4096-byte budget", bytes)
	}
	if !thinned[memo] {
		t.Error("a thinned column is not marked as a sample")
	}
	if len(vals) < 2 || vals[len(vals)-1] < fmt.Sprintf("%08d", n*3/4) {
		t.Errorf("the sample stops at %s of %d: it is the window's start, not the window", vals[len(vals)-1], n)
	}
}

// One transaction rewriting far more than a column's budget, before it
// commits, is bounded too -- the pending half is where a large rewrite lives.
func TestOneHugeTransactionIsBoundedBeforeItCommits(t *testing.T) {
	c := NewCollector(4096, 1<<20)
	for i := 0; i < 100_000; i++ {
		c.Observe(map[Column]string{memo: fmt.Sprintf("%08d", i)})
	}
	c.Commit(1)
	got, thinned := c.Take(1)
	if bytes := len(strings.Join(got[memo], "")); bytes > 4096 {
		t.Fatalf("one transaction held %d bytes of a 4096-byte budget", bytes)
	}
	if !thinned[memo] {
		t.Error("a transaction thinned before it committed is not marked as a sample")
	}
}

// The total budget holds across columns: the largest is thinned first.
func TestTheTotalBudgetHoldsAcrossColumns(t *testing.T) {
	c := NewCollector(1<<20, 8192)
	for i := 0; i < 2000; i++ {
		c.Observe(map[Column]string{
			{"a.t", "x"}: fmt.Sprintf("%08d", i),
			{"a.t", "y"}: fmt.Sprintf("%08d", i),
		})
		c.Commit(uint64(i + 1))
	}
	if c.Held() > 8192 {
		t.Fatalf("held %d bytes of an 8192-byte total", c.Held())
	}
	got, _ := c.Take(2000)
	if len(got[Column{"a.t", "x"}]) == 0 || len(got[Column{"a.t", "y"}]) == 0 {
		t.Error("one column was starved to keep another")
	}
}

// Same stream, same sample: nothing here draws a random number.
func TestTheSampleIsDeterministic(t *testing.T) {
	run := func() string {
		c := NewCollector(2048, 1<<20)
		for i := 0; i < 5000; i++ {
			observe(c, uint64(i+1), fmt.Sprintf("v%d", i))
		}
		got, _ := c.Take(5000)
		return strings.Join(got[memo], ",")
	}
	if run() != run() {
		t.Error("the same stream left two different samples")
	}
}

// Turned off, nothing is held and nothing is taken; turned back on, only what
// arrives afterwards is sampled.
func TestAPausedCollectorHoldsNothingAndResumesFresh(t *testing.T) {
	c := NewCollector(1<<10, 1<<20)
	col := Column{"public.accounts", "iban"}
	c.Observe(map[Column]string{col: "before-committed"})
	c.Commit(10)
	c.Observe(map[Column]string{col: "before-pending"})

	c.Pause()
	if n := c.Held(); n != 0 {
		t.Fatalf("%d bytes held after Pause", n)
	}
	c.Observe(map[Column]string{col: "while-paused"})
	c.Commit(20)
	if values, _ := c.Take(20); len(values) != 0 {
		t.Fatalf("took %v from a paused collector", values)
	}

	c.Resume()
	c.Observe(map[Column]string{col: "after"})
	c.Commit(30)
	values, _ := c.Take(30)
	if got := values[col]; len(got) != 1 || got[0] != "after" {
		t.Fatalf("took %v after Resume; want only the value observed after it", got)
	}
}
