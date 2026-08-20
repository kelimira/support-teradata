package corpus

// Scale reduces generated row counts without changing any shape a discriminator
// reads.
//
// The scenarios were specified at realistic production volumes — a nightly
// purge removing 24,317 rows, an unbatched purge of 200,000 in one transaction.
// Generated literally, the corpus would be tens of megabytes of committed
// fixtures, and a repository that large stops being reviewable.
//
// What a discriminator actually reads is shape: the ratio of rows to table
// size, the modal transaction size and its single partial tail, the
// distribution of keys, the cadence of commits, the growth rate across
// transactions. None of those depend on absolute magnitude.
//
// So counts are divided by Scale and table sizes with them, which holds every
// proportion exactly. Batch sizes are divided too, which preserves what batch
// quantisation actually reads — a modal transaction size with a single partial
// remainder at the tail — because that shape is a property of the ratio between
// batch and total, not of the magnitude of either. Twenty-four batches of ten
// with a tail of three tests the same feature as twenty-four thousand with a
// tail of three hundred.
//
// Each scenario's description records its real-world volume, so the corpus does
// not quietly become a claim about production sizes it was never measured at.
const Scale = 100

// scaled reduces a row count, never below one. A scenario that scaled to zero
// rows would sit in the corpus looking like coverage.
func scaled(n int) int {
	s := n / Scale
	if s < 1 {
		return 1
	}
	return s
}
