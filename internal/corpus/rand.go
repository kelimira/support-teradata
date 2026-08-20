package corpus

// A fixed pseudo-random generator, implemented here on purpose.
//
// math/rand's output is not guaranteed stable across Go releases. A corpus
// whose key distributions came from it would change bytes on a toolchain
// upgrade, which would break the golden-file property silently — the fixtures
// would differ, the regeneration diff would look like real change, and nobody
// would know whether the corpus or the compiler had moved.
//
// splitmix64 is small enough to read, has good distribution, and is frozen the
// moment it is committed. Do not replace it with anything from the standard
// library.
type rng struct{ state uint64 }

func newRNG(seed uint64) *rng { return &rng{state: seed} }

func (r *rng) next() uint64 {
	r.state += 0x9E3779B97F4A7C15
	z := r.state
	z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
	z = (z ^ (z >> 27)) * 0x94D049BB133111EB
	return z ^ (z >> 31)
}

// intn returns a value in [0, n). Modulo bias is irrelevant here: these are
// test fixtures, not cryptography, and reproducibility is the only property
// that matters.
func (r *rng) intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.next() % uint64(n))
}
