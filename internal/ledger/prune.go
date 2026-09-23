package ledger

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// SinceBytes is Since bounded by size instead of by count: it returns evidence
// in commit order, strictly after a position, stopping BEFORE the record that
// would take the canonical bytes returned past budget. At least one envelope
// is returned when any exists, so a single transaction larger than the budget
// still gets judged, alone.
//
// This is the read the windower uses, and the reason is the difference
// between the two bounds. Since decodes every record it returns before the
// caller can look at any of them, so a count limit bounds nothing about
// memory: thirteen transactions of a bulk load, 71 MB on the wire, were
// decoded whole on the first tick after a restart and took the process past
// its memory limit, every restart. Bytes are known before decoding, from the
// index, so this read never decodes past what the window may hold.
//
// The budget counts the record without its newline, which is exactly
// window.Size of the same envelope, so the windower's own accounting and this
// read agree to the byte.
func (l *File) SinceBytes(ctx context.Context, sourceID, lineage string, after evidence.Position, budget int) ([]evidence.Envelope, error) {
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
	var (
		out   []evidence.Envelope
		total int
	)
	for ; i < len(s.entries); i++ {
		r := l.byID[s.entries[i].logicalID]
		n := r.length - 1
		if len(out) > 0 && total+n > budget {
			break
		}
		buf, err := l.readAt(r)
		if err != nil {
			return nil, err
		}
		env, err := evidence.Unmarshal(buf)
		if err != nil {
			return nil, fmt.Errorf("ledger %s holds unreadable evidence for %s: %w", l.path, s.entries[i].logicalID, err)
		}
		out = append(out, env)
		total += n
	}
	return out, nil
}

// Prune drops records of one source and lineage that commit strictly before a
// position, and reports how many. Only evidence a window has been accepted
// for is ever pruned; the caller owns that rule and this does not check it.
//
// The NEWEST record of the stream is never dropped, whatever before says. It
// is what Accepted is derived from on the next open, and a stream that had
// been emptied would otherwise resume from the slot's own position with no
// boundary to state in a coverage gap.
//
// # Compaction, and why it is not deferred
//
// The index hides a dropped record at once; the file is rewritten in the same
// call. Deferring the rewrite until enough of the file was dead would be
// cheaper, and a restart would then read the dead records back: the file is
// the index's only source on open, and nothing in it says which records were
// pruned. A prune that comes undone on restart is not a prune, so the file is
// compacted whenever anything was dropped. What that costs is one sequential
// rewrite of the survivors per closed window, and the survivors are bounded
// by the review period, not by the age of the deployment.
//
// The rewrite goes to a temporary file in the same directory, is fsynced,
// LOCKED, and then renamed over the ledger. Locking before the rename is what
// keeps the guarantee lockExclusive gives: the old lock is on the old inode,
// which the rename orphans, and a second process opening the path in between
// would otherwise find the new file unlocked.
func (l *File) Prune(ctx context.Context, sourceID, lineage string, before evidence.Position) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.f == nil {
		return 0, fmt.Errorf("ledger %s is closed", l.path)
	}
	s := l.streams[streamKey{sourceID: sourceID, lineage: lineage}]
	if s == nil || len(s.entries) == 0 {
		return 0, nil
	}

	// Everything strictly before the position, but never the last entry.
	n := sort.Search(len(s.entries), func(i int) bool { return s.entries[i].ordinal >= before.Ordinal })
	if n > len(s.entries)-1 {
		n = len(s.entries) - 1
	}
	if n == 0 {
		return 0, nil
	}
	for _, e := range s.entries[:n] {
		delete(l.byID, e.logicalID)
	}
	s.entries = append([]fileEntry(nil), s.entries[n:]...)

	if err := l.compact(); err != nil {
		return int64(n), err
	}
	return int64(n), nil
}

// compact rewrites the file with only the records the index still names, in
// their original order, and re-points the index at the new offsets. The
// caller holds mu. Every stream's accepted position is carried across
// unchanged: it is a high-water mark, not a property of the surviving records.
func (l *File) compact() error {
	type survivor struct {
		id string
		r  record
	}
	survivors := make([]survivor, 0, len(l.byID))
	for id, r := range l.byID {
		survivors = append(survivors, survivor{id, r})
	}
	sort.Slice(survivors, func(i, j int) bool { return survivors[i].r.offset < survivors[j].r.offset })

	dir := filepath.Dir(l.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(l.path)+".compact-*")
	if err != nil {
		return fmt.Errorf("compacting ledger %s: %w", l.path, err)
	}
	// On any failure below the temporary file is removed and the ledger keeps
	// its current file and index. The index already hides the dropped
	// records; only the rewrite is lost, and the next prune repeats it.
	abandon := func(err error) error {
		tmp.Close()
		os.Remove(tmp.Name())
		return fmt.Errorf("compacting ledger %s: %w", l.path, err)
	}

	var (
		offset int64
		byID   = make(map[string]record, len(survivors))
	)
	for _, sv := range survivors {
		buf := make([]byte, sv.r.length)
		if _, err := l.f.ReadAt(buf, sv.r.offset); err != nil {
			return abandon(fmt.Errorf("reading record at %d: %w", sv.r.offset, err))
		}
		if _, err := tmp.Write(buf); err != nil {
			return abandon(err)
		}
		byID[sv.id] = record{offset: offset, length: sv.r.length}
		offset += int64(sv.r.length)
	}
	if err := tmp.Sync(); err != nil {
		return abandon(err)
	}
	if err := lockExclusive(tmp); err != nil {
		return abandon(err)
	}
	if err := os.Rename(tmp.Name(), l.path); err != nil {
		return abandon(err)
	}
	// The directory entry must reach the disk too, or a crash right here can
	// bring the old file back with records the caller was told were gone.
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		d.Close()
	}

	old := l.f
	l.f = tmp
	l.sync = tmp.Sync
	l.size = offset
	l.byID = byID
	if _, err := tmp.Seek(offset, 0); err != nil {
		return fmt.Errorf("seeking to the end of compacted ledger %s: %w", l.path, err)
	}
	return old.Close()
}
