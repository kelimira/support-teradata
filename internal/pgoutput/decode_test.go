package pgoutput_test

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// An unknown message type must be an ERROR, never a skip.
//
// The protocol gains message types between versions — Origin, Type, logical
// Message, and the streaming variants of every change. A decoder that ignores
// what it does not recognise drops evidence while reporting success, which is
// the one failure this package exists to make impossible: the whole product
// rests on the claim that what the stream carried is what the finding describes.
func TestAnUnknownMessageTypeIsRefused(t *testing.T) {
	// 'S' and 'E' are protocol version 2 stream markers; we negotiate v1, so
	// their arrival means the connection is not what this decoder assumes and
	// continuing would misparse every message after them. 'Y', 'O' and 'M' are
	// v1 messages and ARE handled — see TestTheNonChangeMessagesAreDecoded.
	for _, b := range []byte{'S', 'E', 'Z', 'Q', 'X', 0x00, 0xff} {
		_, err := pgoutput.Decode([]byte{b, 0x01, 0x02, 0x03})
		if err == nil {
			t.Errorf("message type %q (0x%02x) decoded without error; unrecognised evidence was dropped silently", rune(b), b)
			continue
		}
		if !strings.Contains(err.Error(), "unknown message type") {
			t.Errorf("type %q failed for the wrong reason: %v", rune(b), err)
		}
	}

	if _, err := pgoutput.Decode(nil); err == nil {
		t.Error("an empty message decoded without error")
	}
}

// NULL and unchanged-TOAST are different facts and must not be conflated.
//
// An unchanged TOAST value means the column was not transmitted BECAUSE IT DID
// NOT CHANGE. Reading that as NULL reports the removal of data that is still
// present — a false claim about destruction, from the stage whose whole job is
// to describe destruction accurately.
func TestNullAndUnchangedToastAreDistinct(t *testing.T) {
	// Insert, relation 1, new tuple, three columns: text "x", null, unchanged.
	msg := mustHex(t, "49"+"00000001"+"4e"+"0003"+
		"74"+"00000001"+"78"+ // 't', len 1, "x"
		"6e"+ // 'n' null
		"75") // 'u' unchanged
	v, err := pgoutput.Decode(msg)
	if err != nil {
		t.Fatal(err)
	}
	ins, ok := v.(pgoutput.Insert)
	if !ok {
		t.Fatalf("decoded to %T", v)
	}
	if len(ins.New.Values) != 3 {
		t.Fatalf("got %d columns, expected 3", len(ins.New.Values))
	}
	if ins.New.Values[0].Null || ins.New.Values[0].Unchanged || ins.New.Values[0].Text != "x" {
		t.Errorf("column 0 is %+v, expected the text x", ins.New.Values[0])
	}
	if !ins.New.Values[1].Null || ins.New.Values[1].Unchanged {
		t.Errorf("column 1 is %+v, expected null and not unchanged", ins.New.Values[1])
	}
	if !ins.New.Values[2].Unchanged || ins.New.Values[2].Null {
		t.Errorf("column 2 is %+v, expected unchanged and not null", ins.New.Values[2])
	}
}

// A truncated message must be refused, not decoded from whatever bytes remain.
//
// Lengths come from the stream, so a malformed or short message is evidence
// about the source. Reading past the end would produce a plausible-looking
// record built from adjacent memory, which is worse than an error because
// nothing downstream can tell it apart from a real one.
func TestATruncatedMessageIsRefused(t *testing.T) {
	full := mustHex(t, "42"+"000000002b991cf0"+"0002fc7f23adb5b7"+"0000472f")
	if _, err := pgoutput.Decode(full); err != nil {
		t.Fatalf("the complete message should decode: %v", err)
	}

	// Every proper prefix must fail rather than produce a value.
	for n := 1; n < len(full); n++ {
		if _, err := pgoutput.Decode(full[:n]); err == nil {
			t.Errorf("a %d-byte prefix of a %d-byte Begin decoded without error", n, len(full))
		}
	}

	// A string with no terminator must not swallow the rest of the buffer.
	noTerminator := mustHex(t, "52"+"00000001"+"7177") // 'R', oid, "qw" with no NUL
	if _, err := pgoutput.Decode(noTerminator); err == nil {
		t.Error("a relation with an unterminated namespace decoded without error")
	} else if !strings.Contains(err.Error(), "unterminated") {
		t.Errorf("failed for the wrong reason: %v", err)
	}
}

// A DELETE must carry an identifying tuple. One arriving with a NEW tuple is a
// protocol violation, and accepting it would mean recording a deletion whose
// subject came from the wrong field.
func TestADeleteWithoutAnIdentifyingTupleIsRefused(t *testing.T) {
	bad := mustHex(t, "44"+"00000001"+"4e"+"0001"+"74"+"00000001"+"31") // 'D' ... 'N'
	if _, err := pgoutput.Decode(bad); err == nil {
		t.Fatal("a delete carrying a new tuple decoded without error")
	}

	good := mustHex(t, "44"+"00000001"+"4b"+"0001"+"74"+"00000001"+"31") // 'K'
	v, err := pgoutput.Decode(good)
	if err != nil {
		t.Fatalf("a delete carrying a key tuple should decode: %v", err)
	}
	if d := v.(pgoutput.Delete); d.Old.Kind != pgoutput.TupleKey {
		t.Errorf("tuple kind is %q, expected %q", rune(d.Old.Kind), rune(pgoutput.TupleKey))
	}
}

// An unknown column kind is refused for the same reason as an unknown message
// type: guessing produces a record nothing downstream can distrust.
func TestAnUnknownColumnKindIsRefused(t *testing.T) {
	msg := mustHex(t, "49"+"00000001"+"4e"+"0001"+"7a") // column kind 'z'
	if _, err := pgoutput.Decode(msg); err == nil {
		t.Fatal("an unknown column kind decoded without error")
	}
}

// An UPDATE that changes the key carries the old tuple first. Both shapes occur,
// and reading the old tuple as the new one would report the pre-change row as
// the current state.
func TestAnUpdateCarryingAnOldTupleReadsBoth(t *testing.T) {
	withOld := mustHex(t, "55"+"00000001"+
		"4b"+"0001"+"74"+"00000001"+"31"+ // 'K' old: "1"
		"4e"+"0001"+"74"+"00000001"+"32") // 'N' new: "2"
	v, err := pgoutput.Decode(withOld)
	if err != nil {
		t.Fatal(err)
	}
	u := v.(pgoutput.Update)
	if u.Old == nil {
		t.Fatal("the old tuple was dropped")
	}
	if u.Old.Values[0].Text != "1" || u.New.Values[0].Text != "2" {
		t.Errorf("old=%q new=%q, expected 1 and 2", u.Old.Values[0].Text, u.New.Values[0].Text)
	}

	// And the common shape, with no old tuple at all.
	withoutOld := mustHex(t, "55"+"00000001"+"4e"+"0001"+"74"+"00000001"+"32")
	v, err = pgoutput.Decode(withoutOld)
	if err != nil {
		t.Fatal(err)
	}
	if u := v.(pgoutput.Update); u.Old != nil {
		t.Errorf("an old tuple was invented: %+v", u.Old)
	}
}
