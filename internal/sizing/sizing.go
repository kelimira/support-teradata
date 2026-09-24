// Package sizing is the arithmetic between a task's memory and the largest
// transaction the agent holds whole.
//
// One place, because two stages need the same answer: the decoder asks how
// much of a transaction it may hold before it counts instead, and the rule
// stage asks which task size would have held a transaction that was counted.
// If the two disagreed, the agent would recommend a size that still does not
// hold the transaction it was recommended for.
package sizing

// GoLimitPercent is the share of the task's memory the Go heap may plan to
// use, set as GOMEMLIMIT when nothing else sets it. The rest is stacks, the
// runtime's own structures, and the kernel's page cache of the ledger, which
// the cgroup charges too.
const GoLimitPercent = 80

// TransactionPercent is the share of the Go memory limit one open
// transaction may hold, minimised, before the decoder counts it instead.
//
// It is not 50%, and the reason is measured rather than argued. Holding a
// transaction is not the largest thing the agent does with it: judging the
// window it lands in decodes it again from the ledger and builds the feature
// maps over it, and bench/burst puts that peak at 1.3 to 1.6 times the held
// size (250,000 deleted rows: 103 MiB held, 162 MiB peak live heap; 500,000:
// 206 MiB held, 266 MiB peak). While that window is judged, the stream can be
// assembling the next transaction, up to this budget again. So the worst case
// is about 2.6 budgets, and at 30% that is 78% of the Go limit, 62% of the
// task: room for the steady heap and the collector. At 50% the same case is
// 130% of the Go limit, past the task's memory, which is the crash loop this
// exists to end.
//
// At the smallest task, 512 MiB, the budget is 123 MiB: about 275,000
// deleted rows or 170,000 inserted ones under a single integer key, at the
// decoder's estimate of 468 and 756 bytes held for each.
const TransactionPercent = 30

// HeadroomPercent is how much larger than a transaction's estimated size a
// recommended task's budget must be. The estimate is conservative already;
// this is so the next transaction like it, a little larger, still fits.
const HeadroomPercent = 125

// AssumedTaskMiB is the task size the budget is derived from when no memory
// limit can be found at all. It is the smallest task the module deploys, so
// an agent that cannot see its limit counts early rather than dies: the
// wrong answer here in one direction is a weaker finding on a very large
// transaction, and in the other a crash loop holding write-ahead log.
const AssumedTaskMiB = 512

// PresetMiB is the task memory of the four sizes the product offers --
// small, medium, large and xlarge -- smallest first. A recommendation is one
// of these whenever one of them is enough.
var PresetMiB = []int{512, 1024, 2048, 4096}

// MaxTaskMiB is the most memory a Fargate task can be given.
const MaxTaskMiB = 16384

// GoLimit is the Go memory limit the agent sets for a task of this many
// bytes.
func GoLimit(taskBytes int64) int64 { return taskBytes / 100 * GoLimitPercent }

// Budget is how many bytes of one open transaction the agent holds under a
// Go memory limit.
func Budget(goLimit int64) int64 { return goLimit / 100 * TransactionPercent }

// TaskBudget is Budget for a task of mib MiB that sets its Go limit the way
// the agent does.
func TaskBudget(mib int) int64 { return Budget(GoLimit(int64(mib) << 20)) }

// Recommend returns the task memory, in MiB, whose budget holds a
// transaction of heldBytes with headroom: the smallest preset that does, and
// past the largest preset the smallest multiple of 1024 MiB that does. That
// can be more than MaxTaskMiB, which no Fargate task can be given, and a
// caller saying what to do about it must say so.
func Recommend(heldBytes int64) int {
	need := heldBytes / 100 * HeadroomPercent
	for _, mib := range PresetMiB {
		if TaskBudget(mib) >= need {
			return mib
		}
	}
	mib := PresetMiB[len(PresetMiB)-1]
	for TaskBudget(mib) < need {
		mib += 1024
	}
	return mib
}
