package ledger

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// File is a ledger that survives the process.
//
// # Why this exists
//
// The pipeline's founding rule is that a source may never acknowledge a
// position whose evidence is not durably accepted. Until this existed the only
// implementation was a map in memory, so the rule was enforced against a
// promise nothing could keep: a run accepted ten transactions, told PostgreSQL
// it could release the write-ahead log, and a restart found ONE. Nine
// transactions and 450 deleted rows were gone permanently, and nothing reported
// a loss (issue #102).
//
// # Why a file rather than SQLite
//
// The ledger needs durability and idempotency, not SQL. `Accept`, `Get`,
// `Since` and `Accepted` are an append-only log with an index over it, and the
// conformance suite already says exactly what they must do. Against that, the
// cgo driver breaks the static cross-compilation single-binary distribution
// rests on, and the pure-Go one is a very large transpiled dependency for a
// project whose whole module list is two entries.
//
// There is a second reason, and it is the one that decides it. This file is the
// EVIDENCE. A record somebody can read with `cat`, months later, on a machine
// that has never heard of Quell, is a better artifact than a database file that
// needs a matching library version to open. The format is the same NDJSON the
// rest of the product speaks.
//
// # Durability
//
// Every accepted transaction is written and FSYNCED BEFORE Accept RETURNS.
// That is the whole point: the caller acknowledges on the strength of this
// return value, and an fsync deferred for throughput would put the defect back
// exactly where it was. One transaction per fsync is slow -- a few milliseconds
// each -- and that is a deliberate trade of throughput for the property the
// component exists to provide.
//
// # Crash recovery
//
// A record is one line ending in a newline. A crash mid-write leaves a partial
// line at the end of the file, which is TRUNCATED on open: everything after the
// last newline is discarded, because a half-written transaction was never
// acknowledged and must not be read as though it were.
//
// A complete line that does not parse is a different thing and is NOT
// discarded. It means the file was corrupted rather than interrupted, and
// silently dropping evidence is the defect this component exists to prevent, so
// opening fails and says which line.
type File struct {
	mu   sync.Mutex
	path string
	f    *os.File
	size int64

	// byID locates a record without holding it. Keeping the envelopes in memory
	// would make this a memory ledger that also writes to disk, and the reason
	// to have it is that the evidence outlives the process.
	byID map[string]record

	streams map[streamKey]*fileStream

	// bw buffers Accept's writes; see Accept. Guarded by mu.
	bw *bufio.Writer

	// sync is what durability actually is here, held as a field so a test can
	// make it fail. Nothing else could reach the rollback below: an fsync
	// failure needs a full disk or failing hardware, and coverage showed the
	// branch was never executed by any test in the suite.
	sync func() error

	// syncs counts completed fsyncs, so a test can assert that one happened
	// before Accept returned. It checks the CALL, not the hardware: no test
	// running in a process can observe a missing fsync, because Close flushes
	// to the operating system and a reopen in the same session reads the data
	// back whether or not it ever reached a platter. Only losing power
	// distinguishes them. This exists to catch the plausible regression --
	// somebody moving the sync out of the hot path for throughput -- rather
	// than to claim the property is proven.
	syncs int
}

type record struct {
	offset int64
	length int
}

type fileStream struct {
	entries  []fileEntry
	accepted evidence.Position
	hasAny   bool
}

type fileEntry struct {
	ordinal   uint64
	logicalID string
	// at is the commit time, unix nanoseconds: what a reader needs to cut
	// windows without decoding the record. See Meta.
	at int64
}

// OpenFile opens or creates a ledger at path, recovering whatever is already
// there.
func OpenFile(path string) (*File, error) {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("ledger directory %s: %w", dir, err)
		}
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("opening ledger %s: %w", path, err)
	}

	// Before reading a byte. Two handles on one path corrupt the log beyond
	// recovery, so the second must fail at open rather than at the restart that
	// discovers a spliced record.
	if err := lockExclusive(f); err != nil {
		f.Close()
		return nil, fmt.Errorf("opening ledger %s: %w", path, err)
	}

	l := &File{
		path:    path,
		f:       f,
		sync:    f.Sync,
		byID:    map[string]record{},
		streams: map[streamKey]*fileStream{},
	}
	if err := l.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

// Path is where this ledger is stored, so an operator can find the evidence.
func (l *File) Path() string { return l.path }

// recover reads the existing log, builds the index, and discards a trailing
// partial record.
func (l *File) recover() error {
	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewinding ledger: %w", err)
	}

	r := bufio.NewReaderSize(l.f, 1<<20)
	var offset int64
	line := 0

	for {
		buf, err := r.ReadBytes('\n')
		if len(buf) > 0 && (err == nil || errors.Is(err, io.EOF)) {
			if err != nil {
				// No trailing newline: the process died mid-write. Everything
				// from here on was never acknowledged.
				break
			}
			line++
			env, uerr := evidence.Unmarshal(bytes.TrimRight(buf, "\n"))
			if uerr != nil {
				// Complete but unreadable: corrupted, not interrupted. Refusing
				// is the point -- a ledger that skips a record it cannot read
				// is lossy in exactly the way this component exists to prevent.
				return fmt.Errorf("ledger %s line %d is complete but does not parse, so the file is corrupt rather than truncated: %w",
					l.path, line, uerr)
			}
			l.index(env, offset, len(buf))
			offset += int64(len(buf))
			continue
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("reading ledger %s: %w", l.path, err)
		}
	}

	// Discard anything after the last complete record.
	if err := l.f.Truncate(offset); err != nil {
		return fmt.Errorf("truncating a partial record from %s: %w", l.path, err)
	}
	if _, err := l.f.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("seeking to the end of %s: %w", l.path, err)
	}
	l.size = offset
	return nil
}

// index records one already-durable envelope. It does not write anything.
//
// A logical id already present is REPLACED rather than appended, and the stream
// entry is not duplicated. Accept cannot produce a duplicate -- it checks byID
// first -- but RECOVERY can read one from a file that holds the same record
// twice, which a restore, a concatenation, or the overwrite that two handles
// used to cause all produce.
//
// Appending unconditionally made Len() and Since() disagree: the map held one
// entry and the stream held two, so Since returned the same transaction twice
// and every count derived from it was inflated. Accept afterwards found the id
// present and reported "already stored", so the duplicate was never repaired.
func (l *File) index(e evidence.Envelope, offset int64, length int) {
	id := e.LogicalID()
	_, seen := l.byID[id]
	l.byID[id] = record{offset: offset, length: length}
	if seen {
		// The stream already names this transaction. Point it at the record
		// that survived; adding a second entry would report it twice.
		return
	}

	key := streamKey{sourceID: e.SourceID, lineage: e.Lineage}
	s := l.streams[key]
	if s == nil {
		s = &fileStream{}
		l.streams[key] = s
	}
	s.insert(fileEntry{ordinal: e.Commit.Ordinal, logicalID: id, at: e.CommitTime.Time().UnixNano()})
	if !s.hasAny || s.accepted.Ordinal < e.Commit.Ordinal {
		s.accepted, s.hasAny = e.Commit, true
	}
}

func (s *fileStream) insert(e fileEntry) {
	i := sort.Search(len(s.entries), func(i int) bool { return s.entries[i].ordinal >= e.ordinal })
	s.entries = append(s.entries, fileEntry{})
	copy(s.entries[i+1:], s.entries[i:])
	s.entries[i] = e
}

// Accept stores a transaction durably, or reports that it was already stored.
func (l *File) Accept(ctx context.Context, e evidence.Envelope) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Everything fallible before anything is mutated: a rejected envelope must
	// leave nothing behind, on disk least of all.
	if err := e.Validate(); err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidEvidence, err)
	}
	id := e.LogicalID()

	l.mu.Lock()
	defer l.mu.Unlock()

	if stored, exists := l.byID[id]; exists {
		// The header first, from a bounded read: a record too large to
		// hold is exactly the one that must not be read whole to find out
		// it was already stored. See atAnotherResolution.
		prefix, err := l.readPrefix(stored, headerRead)
		if err != nil {
			return false, err
		}
		if same, decided := atAnotherResolution(prefix, e); decided {
			if !same {
				return false, fmt.Errorf("%w: %s", ErrConflictingEvidence, id)
			}
			return false, nil
		}
		canonical, err := evidence.Marshal(e)
		if err != nil {
			return false, fmt.Errorf("%w: %w", ErrInvalidEvidence, err)
		}
		have, err := l.readAt(stored)
		if err != nil {
			return false, err
		}
		if !bytes.Equal(have, canonical) {
			return false, fmt.Errorf("%w: %s", ErrConflictingEvidence, id)
		}
		return false, nil
	}

	// Written change by change, straight to the file: the canonical bytes of
	// a large transaction are never held as one buffer beside the decoded
	// transaction they came from (evidence.WriteLine says what that cost).
	// Nothing is indexed until the write and the sync have both succeeded,
	// and a failure of either, a marshalling failure part-way included,
	// truncates the file back to where it was, so a rejected envelope still
	// leaves nothing behind and the next open does not recover a record this
	// call reported as not accepted.
	//
	// The buffer is the ledger's own, reset per record: one per call cost
	// 64 KB for every transaction, 80% of what the agent allocated under
	// steady traffic of small ones.
	if l.bw == nil {
		l.bw = bufio.NewWriterSize(nil, 64<<10)
	}
	l.bw.Reset(io.NewOffsetWriter(l.f, l.size))
	length, err := evidence.WriteLine(l.bw, e)
	if err == nil {
		err = l.bw.Flush()
	}
	l.bw.Reset(nil)
	if err != nil {
		_ = l.f.Truncate(l.size)
		return false, fmt.Errorf("writing to ledger %s: %w", l.path, err)
	}
	// BEFORE returning, not after. The caller acknowledges a replication
	// position on the strength of this return value.
	if err := l.sync(); err != nil {
		_ = l.f.Truncate(l.size)
		return false, fmt.Errorf("syncing ledger %s: %w", l.path, err)
	}
	l.syncs++

	l.index(e, l.size, int(length))
	l.size += length
	return true, nil
}

// readAt returns the canonical bytes of one stored record, without its newline.
//
// Every record the index names was either parsed strictly when the file was
// opened or written by Accept from Marshal, which is why the reads below
// decode with evidence.UnmarshalCanonical rather than paying for a second
// strict parse of bytes that already passed one.
func (l *File) readAt(r record) ([]byte, error) {
	buf := make([]byte, r.length)
	if _, err := l.f.ReadAt(buf, r.offset); err != nil {
		return nil, fmt.Errorf("reading ledger %s at %d: %w", l.path, r.offset, err)
	}
	return bytes.TrimRight(buf, "\n"), nil
}

// headerRead is how much of a stored record is read to find its header. The
// header is a few hundred bytes; the rest is margin for a long source id.
const headerRead = 4 << 10

// readPrefix returns up to n bytes from the start of one stored record.
func (l *File) readPrefix(r record, n int) ([]byte, error) {
	if r.length < n {
		n = r.length
	}
	buf := make([]byte, n)
	if _, err := l.f.ReadAt(buf, r.offset); err != nil {
		return nil, fmt.Errorf("reading ledger %s at %d: %w", l.path, r.offset, err)
	}
	return buf, nil
}

// Get retrieves accepted evidence by logical id.
func (l *File) Get(ctx context.Context, logicalID string) (evidence.Envelope, bool, error) {
	if err := ctx.Err(); err != nil {
		return evidence.Envelope{}, false, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	r, ok := l.byID[logicalID]
	if !ok {
		return evidence.Envelope{}, false, nil
	}
	buf, err := l.readAt(r)
	if err != nil {
		return evidence.Envelope{}, false, err
	}
	env, err := evidence.UnmarshalCanonical(buf)
	if err != nil {
		return evidence.Envelope{}, false, fmt.Errorf("ledger %s holds unreadable evidence for %s: %w", l.path, logicalID, err)
	}
	return env, true, nil
}

// Since returns accepted evidence in commit order, strictly after a position.
func (l *File) Since(ctx context.Context, sourceID, lineage string, after evidence.Position, limit int) ([]evidence.Envelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	s := l.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil {
		return nil, nil
	}

	i := sort.Search(len(s.entries), func(i int) bool { return s.entries[i].ordinal > after.Ordinal })
	var out []evidence.Envelope
	for ; i < len(s.entries); i++ {
		if limit > 0 && len(out) == limit {
			break
		}
		buf, err := l.readAt(l.byID[s.entries[i].logicalID])
		if err != nil {
			return nil, err
		}
		env, err := evidence.UnmarshalCanonical(buf)
		if err != nil {
			return nil, fmt.Errorf("ledger %s holds unreadable evidence for %s: %w", l.path, s.entries[i].logicalID, err)
		}
		out = append(out, env)
	}
	return out, nil
}

// Accepted reports the highest durably accepted position for a lineage.
func (l *File) Accepted(ctx context.Context, sourceID, lineage string) (evidence.Position, bool, error) {
	if err := ctx.Err(); err != nil {
		return evidence.Position{}, false, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	s := l.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil || !s.hasAny {
		return evidence.Position{}, false, nil
	}
	return s.accepted, true, nil
}

// Len reports how many transactions are stored, for tests and for reporting.
func (l *File) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.byID)
}

// Syncs reports how many times the log has been fsynced. See the field comment:
// this is a check on the call, not on the disk.
func (l *File) Syncs() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.syncs
}

// Close releases the file. Accepted evidence is already durable; there is
// nothing to flush.
func (l *File) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}
