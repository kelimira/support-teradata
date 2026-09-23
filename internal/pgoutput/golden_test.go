package pgoutput_test

import (
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

// The decoded VALUES of the captured messages, pinned exactly.
//
// Without this, a field could be read from the wrong offset, scaled wrongly, or
// discarded entirely and every existing test stayed green: the suite counted
// messages and checked shapes, and asserted almost no value against the bytes it
// came from. Mutations that swapped the two commit LSNs, moved the epoch by a
// day, moved it by a year, and discarded the replica identity all survived.
//
// The timestamp below is independently confirmed twice: hand-decoded from the
// hex (840,572,943,054,263 µs after 2000-01-01 = 9,728 days + 73,743 s), and
// cross-checked against the row inserted in that same transaction, whose
// created_at is 2026-08-20 20:29:03.052105+00 — 2.158 ms before its own commit.
func TestTheFirstMessageOfEachTypeDecodesToKnownValues(t *testing.T) {
	const wantTime = "2026-08-20T20:29:03.054263Z"

	var sawBegin, sawCommit, sawRelation, sawTruncate bool
	for _, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			t.Fatalf("captured message %q: %v", rune(m[0]), err)
		}
		switch x := v.(type) {
		case pgoutput.Begin:
			if sawBegin {
				continue
			}
			sawBegin = true
			if x.XID != 18223 {
				t.Errorf("begin xid is %d, expected 18223", x.XID)
			}
			if x.FinalLSN != 731454704 {
				t.Errorf("begin final lsn is %d, expected 731454704", x.FinalLSN)
			}
			if got := x.CommitTime.UTC().Format("2006-01-02T15:04:05.000000Z"); got != wantTime {
				t.Errorf("begin time is %s, expected %s", got, wantTime)
			}

		case pgoutput.Commit:
			if sawCommit {
				continue
			}
			sawCommit = true
			if x.Flags != 0 {
				t.Errorf("commit flags is %d, expected 0", x.Flags)
			}
			// These two differ, so reading them in the wrong order is visible.
			// The commit LSN becomes the envelope's ordinal, so a swap changes
			// every transaction's logical identity.
			if x.CommitLSN != 731454704 {
				t.Errorf("commit lsn is %d, expected 731454704", x.CommitLSN)
			}
			if x.EndLSN != 731454752 {
				t.Errorf("end lsn is %d, expected 731454752", x.EndLSN)
			}
			if got := x.CommitTime.UTC().Format("2006-01-02T15:04:05.000000Z"); got != wantTime {
				t.Errorf("commit time is %s, expected %s", got, wantTime)
			}

		case pgoutput.Relation:
			if sawRelation {
				continue
			}
			sawRelation = true
			if x.OID != 22595 || x.Namespace != "qw" || x.Name != "events" {
				t.Errorf("relation is %d %s.%s, expected 22595 qw.events", x.OID, x.Namespace, x.Name)
			}
			if x.ReplicaIdentity != 'd' {
				t.Errorf("replica identity is %q, expected 'd'", rune(x.ReplicaIdentity))
			}
			want := []pgoutput.Column{
				{Key: true, Name: "id", TypeOID: 20, TypeMod: -1},
				{Key: false, Name: "payload", TypeOID: 25, TypeMod: -1},
				{Key: false, Name: "created_at", TypeOID: 1184, TypeMod: -1},
			}
			if len(x.Columns) != len(want) {
				t.Fatalf("relation has %d columns, expected %d", len(x.Columns), len(want))
			}
			for i, w := range want {
				if x.Columns[i] != w {
					t.Errorf("column %d is %+v, expected %+v", i, x.Columns[i], w)
				}
			}

		case pgoutput.Truncate:
			sawTruncate = true
			if len(x.RelationOIDs) != 1 || x.RelationOIDs[0] != 22604 {
				t.Errorf("truncate oids are %v, expected [22604]", x.RelationOIDs)
			}
		}
	}

	for name, saw := range map[string]bool{
		"begin": sawBegin, "commit": sawCommit, "relation": sawRelation, "truncate": sawTruncate,
	} {
		if !saw {
			t.Errorf("no %s message in the capture; nothing was pinned about it", name)
		}
	}
}

// TRUNCATE's option flags carry CASCADE and RESTART IDENTITY. The capture's are
// zero, so discarding the field is invisible there — a synthetic message is the
// only way to pin it.
func TestTruncateOptionsAreRead(t *testing.T) {
	for _, opts := range []uint8{0, 1, 2, 3} {
		msg := append([]byte{'T', 0, 0, 0, 1, opts}, 0, 0, 0x58, 0x4c)
		v, err := pgoutput.Decode(msg)
		if err != nil {
			t.Fatalf("options %d: %v", opts, err)
		}
		if got := v.(pgoutput.Truncate).Options; got != opts {
			t.Errorf("options decoded as %d, expected %d", got, opts)
		}
	}
}
