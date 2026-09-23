package pgoutput_test

import (
	"bufio"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

// EVERY message must be fully consumed. One corrupt byte otherwise produces
// valid, accepted, wrong evidence.
//
// Measured before this check existed: appending garbage to any captured message
// was accepted 920 times out of 920, and single-byte mutations produced 185
// decodes that left bytes unread. Two of those validated clean while asserting
// something false — see the two tests below.
func TestTrailingBytesAreRefused(t *testing.T) {
	for i, m := range captured(t) {
		for _, extra := range [][]byte{{0x00}, {0xff, 0xff}, []byte("junk")} {
			longer := append(append([]byte{}, m...), extra...)
			if _, err := pgoutput.Decode(longer); err == nil {
				t.Errorf("message %d (%q) with %d extra byte(s) decoded without error",
					i, rune(m[0]), len(extra))
			} else if !strings.Contains(err.Error(), "unread") {
				t.Errorf("message %d rejected for the wrong reason: %v", i, err)
			}
		}
		// And the message itself must still decode.
		if _, err := pgoutput.Decode(m); err != nil {
			t.Errorf("message %d no longer decodes: %v", i, err)
		}
	}
}

// A TRUNCATE whose relation count is corrupted from 1 to 0 emptied a table and
// recorded nothing. Before the consumption check it produced an envelope with
// ZERO changes that passed Validate — evidence silently dropped, which is the
// invariant this product rests on.
func TestACorruptedTruncateCountCannotVanishTheEvent(t *testing.T) {
	good := mustHex(t, "54"+"00000001"+"00"+"0000584c")
	if _, err := pgoutput.Decode(good); err != nil {
		t.Fatalf("the well-formed truncate should decode: %v", err)
	}

	zeroed := mustHex(t, "54"+"00000000"+"00"+"0000584c")
	if _, err := pgoutput.Decode(zeroed); err == nil {
		t.Fatal("a truncate claiming zero relations while carrying one decoded cleanly; the event would vanish")
	}
}

// Flipping an UPDATE's tuple-kind byte from 'K' to 'N' made the decoder read the
// OLD tuple as the new one, discard the real new tuple, and emit a key-tuple
// NULL placeholder as an asserted SQL NULL — the pre-change row recorded as the
// resulting row.
func TestAFlippedUpdateTupleKindCannotSwapOldForNew(t *testing.T) {
	correct := mustHex(t, "55"+"00000001"+
		"4b"+"0002"+"74"+"00000001"+"31"+"74"+"00000001"+"32"+
		"4e"+"0002"+"74"+"00000001"+"33"+"74"+"00000001"+"34")
	v, err := pgoutput.Decode(correct)
	if err != nil {
		t.Fatalf("the well-formed update should decode: %v", err)
	}
	if u := v.(pgoutput.Update); u.Old == nil || u.New.Values[0].Text != "3" {
		t.Fatalf("baseline decode is wrong: old=%v new=%v", u.Old, u.New.Values)
	}

	// The same bytes with 'K' (0x4b) flipped to 'N' (0x4e).
	flipped := mustHex(t, "55"+"00000001"+
		"4e"+"0002"+"74"+"00000001"+"31"+"74"+"00000001"+"32"+
		"4e"+"0002"+"74"+"00000001"+"33"+"74"+"00000001"+"34")
	if _, err := pgoutput.Decode(flipped); err == nil {
		t.Fatal("a flipped tuple-kind byte decoded cleanly; the pre-change row would be recorded as the result")
	}
}

// A user-defined type makes PostgreSQL emit a Type message BEFORE the relation.
// Measured on a live PostgreSQL 15: one enum column turned the stream into
// B, Y, R, I, C. Refusing 'Y' stopped the decode path on any schema containing
// an enum, a domain, or an extension type such as citext or PostGIS geometry.
func TestAUserDefinedTypeDoesNotStopTheStream(t *testing.T) {
	f, err := os.Open("../../testdata/pgoutput/user-type.hex")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	s := pgoutput.NewStream("qw", "1")
	var envs int
	var sawType bool
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if sc.Text() == "" {
			continue
		}
		raw, err := hex.DecodeString(sc.Text())
		if err != nil {
			t.Fatal(err)
		}
		v, err := pgoutput.Decode(raw)
		if err != nil {
			t.Fatalf("message %q from a live database failed to decode: %v", rune(raw[0]), err)
		}
		if ty, ok := v.(pgoutput.Typ); ok {
			sawType = true
			if ty.Name == "" {
				t.Error("the type message carries no name")
			}
			t.Logf("type message: %s.%s (oid %d)", ty.Namespace, ty.Name, ty.OID)
		}
		env, err := s.Apply(v)
		if err != nil {
			t.Fatalf("applying %T: %v", v, err)
		}
		if env != nil {
			envs++
			if err := env.Validate(); err != nil {
				t.Errorf("the transaction does not satisfy the contract: %v", err)
			}
			if len(env.Changes) == 0 {
				t.Error("the transaction inserted a row and recorded no change")
			}
		}
	}
	if !sawType {
		t.Fatal("the fixture contains no Type message; this test proved nothing")
	}
	if envs == 0 {
		t.Fatal("no transaction was produced")
	}
}

// The three non-change v1 messages decode and are ignored by the stream rather
// than stopping it.
func TestTheNonChangeMessagesAreDecoded(t *testing.T) {
	origin := mustHex(t, "4f"+"0000000000000064"+"6e6f646531"+"00")
	v, err := pgoutput.Decode(origin)
	if err != nil {
		t.Fatalf("origin: %v", err)
	}
	if o := v.(pgoutput.Origin); o.Name != "node1" || o.CommitLSN != 100 {
		t.Errorf("origin decoded as %+v", o)
	}

	msg := mustHex(t, "4d"+"01"+"0000000000000064"+"707265"+"00"+"00000002"+"6869")
	v, err = pgoutput.Decode(msg)
	if err != nil {
		t.Fatalf("message: %v", err)
	}
	m := v.(pgoutput.Msg)
	if !m.Transactional || m.Prefix != "pre" || string(m.Content) != "hi" {
		t.Errorf("message decoded as %+v content=%q", m, m.Content)
	}

	// All three must pass through the stream without stopping it.
	s := pgoutput.NewStream("s", "1")
	s.Apply(pgoutput.Begin{XID: 1, FinalLSN: 1})
	for _, nonChange := range []any{
		pgoutput.Typ{OID: 1, Namespace: "public", Name: "mood"},
		pgoutput.Origin{CommitLSN: 1, Name: "n"},
		pgoutput.Msg{Prefix: "p"},
	} {
		if env, err := s.Apply(nonChange); err != nil || env != nil {
			t.Errorf("%T stopped the stream: env=%v err=%v", nonChange, env, err)
		}
	}
	env, err := s.Apply(pgoutput.Commit{CommitLSN: 2, EndLSN: 3, CommitTime: time.Now()})
	if err != nil || env == nil {
		t.Errorf("the transaction did not complete: %v", err)
	}
}

// A column length near 2^32 must be refused before it is converted to int. On a
// 32-bit build that conversion is negative, and a negative bound passes the
// bounds check before the slice expression panics — turning a bad byte into a
// crash, which this package's contract says must not happen.
func TestAnAbsurdColumnLengthIsRefusedNotConverted(t *testing.T) {
	for _, length := range []string{"ffffffff", "7fffffff", "80000000"} {
		msg := mustHex(t, "49"+"00000001"+"4e"+"0001"+"74"+length)
		if _, err := pgoutput.Decode(msg); err == nil {
			t.Errorf("a column claiming 0x%s bytes decoded without error", length)
		}
	}
}
