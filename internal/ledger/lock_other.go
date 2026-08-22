//go:build !unix

package ledger

import (
	"errors"
	"os"
)

// lockExclusive refuses on platforms without flock.
//
// Returning nil here would be worse than failing: the ledger would open, accept
// evidence, report every write durable, and let a second handle overwrite it --
// which is measured to lose transactions AND leave a file that never opens
// again. A ledger that cannot protect itself must say so rather than pretend.
func lockExclusive(*os.File) error {
	return errors.New("the durable ledger needs an exclusive file lock, which this platform does not provide")
}
