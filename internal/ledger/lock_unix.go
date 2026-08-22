//go:build unix

package ledger

import (
	"fmt"
	"os"
	"syscall"
)

// lockExclusive takes an exclusive advisory lock on the open ledger file.
//
// WITHOUT IT, TWO HANDLES ON ONE PATH DESTROY THE LEDGER. Each keeps its own
// idea of the end of the file and writes with WriteAt, so the second overwrites
// the first's records at the same offsets. Measured on three transactions
// accepted across two handles:
//
//	a.Len=2 b.Len=1
//	a.Accepted=300 b.Accepted=200   (both reported durable)
//	file holds 1 line for 3 accepted transactions
//	reopen fails: line 1 is complete but does not parse
//
// Every Accept returned success and fsynced; one spliced line survived; and the
// next open -- the restart at which recovery is the entire point -- fails
// permanently. Silent loss AND a ledger that cannot be read again, in the
// component whose reason to exist is that neither may happen (#102).
//
// Two handles is not a contrived case: a supervisor respawning before the old
// process has exited, an operator running the binary twice, or a restart that
// overlaps its predecessor all produce it.
//
// FLOCK RATHER THAN A LOCK FILE, because the kernel releases it when the
// process dies. A lock file survives a crash and turns a recoverable outage
// into a ledger nobody can open without knowing to delete something.
func lockExclusive(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("another process already holds this ledger: %w", err)
	}
	return nil
}
