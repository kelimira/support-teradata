package evidence

import (
	"bytes"
	"strings"
	"testing"
)

func TestNDJSONRoundTrip(t *testing.T) {
	var all []Envelope
	for _, envelopes := range scenarios() {
		all = append(all, envelopes...)
	}

	var buf bytes.Buffer
	if err := WriteNDJSON(&buf, all); err != nil {
		t.Fatal(err)
	}
	if lines := bytes.Count(buf.Bytes(), []byte("\n")); lines != len(all) {
		t.Errorf("expected one line per envelope: %d envelopes, %d lines", len(all), lines)
	}

	decoded, err := ReadNDJSON(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != len(all) {
		t.Fatalf("read back %d envelopes, wrote %d", len(decoded), len(all))
	}

	var again bytes.Buffer
	if err := WriteNDJSON(&again, decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf.Bytes(), again.Bytes()) {
		t.Error("re-encoding decoded envelopes did not reproduce the original bytes")
	}
}

// Order is part of the contract. A reader that reorders would silently break
// the recovery boundary and every rolling window.
func TestNDJSONPreservesOrder(t *testing.T) {
	envelopes := []Envelope{
		base(0x300, "2026-08-19T14:00:03.000000Z"),
		base(0x100, "2026-08-19T14:00:01.000000Z"),
		base(0x200, "2026-08-19T14:00:02.000000Z"),
	}
	var buf bytes.Buffer
	if err := WriteNDJSON(&buf, envelopes); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadNDJSON(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	for i := range envelopes {
		if decoded[i].Commit.Ordinal != envelopes[i].Commit.Ordinal {
			t.Fatalf("position %d: read %x, wrote %x",
				i, decoded[i].Commit.Ordinal, envelopes[i].Commit.Ordinal)
		}
	}
}

// A malformed line must be an error naming the line, not a silently dropped
// record. Evidence that disappears quietly is the failure mode this whole
// package exists to avoid.
func TestMalformedLineIsReportedWithItsPosition(t *testing.T) {
	good, err := Marshal(base(0x100, "2026-08-19T14:00:01.000000Z"))
	if err != nil {
		t.Fatal(err)
	}
	input := string(good) + "\n" + `{"schema_version":` + "\n" + string(good) + "\n"

	if _, err := ReadNDJSON(strings.NewReader(input)); err == nil {
		t.Fatal("expected a malformed line to be rejected")
	} else if !strings.Contains(err.Error(), "line 2") {
		t.Errorf("error should name the offending line, got: %v", err)
	}
}

func TestBlankLinesAreSkipped(t *testing.T) {
	good, err := Marshal(base(0x100, "2026-08-19T14:00:01.000000Z"))
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadNDJSON(strings.NewReader("\n" + string(good) + "\n\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != 1 {
		t.Fatalf("expected 1 envelope, got %d", len(decoded))
	}
}

// An unexpected field means the producer and this reader disagree about the
// contract. Accepting it silently would let that drift go unnoticed.
func TestUnknownFieldIsRejected(t *testing.T) {
	if _, err := Unmarshal([]byte(`{"schema_version":"1","invented_field":true}`)); err == nil {
		t.Fatal("expected an unknown field to be rejected")
	}
}

func TestBadTimestampNamesTheExpectedLayout(t *testing.T) {
	_, err := Unmarshal([]byte(`{"schema_version":"1","commit_time":"2026-08-19T14:32:07Z"}`))
	if err == nil {
		t.Fatal("expected a non-canonical timestamp to be rejected")
	}
	if !strings.Contains(err.Error(), TimestampLayout) {
		t.Errorf("error should name the expected layout, got: %v", err)
	}
}
