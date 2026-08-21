package retention

// HumanBytesForTest exposes humanBytes to the external live test, which compares
// it against a real pg_size_pretty on a real server. That comparison is the only
// thing that makes the "renders figures the way psql does" claim true rather
// than merely repeated -- an in-package table asserting what pg_size_pretty
// returns is a second opinion, not a check, and the first one was wrong.
//
// In _test.go, so it is not part of the package's API.
func HumanBytesForTest(n uint64) string { return humanBytes(n) }
