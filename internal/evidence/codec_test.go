package evidence

import (
	"bytes"
	"os"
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

// WriteLine is MarshalLine written change by change. It must be the same bytes
// for every envelope, including the ones whose strings look like the field it
// splices at, and the ones with no changes or an empty list of them.
func TestWriteLineIsMarshalLine(t *testing.T) {
	var cases []Envelope
	for _, path := range []string{"../../testdata/corpus/mal-01-mass-delete.ndjson", "../../testdata/corpus/ben-12-etl-reload-later-transaction.ndjson", "../../testdata/corpus/mal-05-ransom-note.ndjson"} {
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		envs, err := ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		cases = append(cases, envs...)
	}
	tricky := cases[0]
	tricky.TransactionRef = `"changes":null,<&>`
	sneaky := `"changes":null`
	tricky.Changes = append([]Change(nil), tricky.Changes[:2]...)
	tricky.Changes[0].Key = map[string]*string{`"changes":null`: &sneaky, "é ": &sneaky}
	tricky.Warnings = []Warning{{Code: "x", Detail: `],"changes":null`}}
	none := cases[0]
	none.Changes = nil
	empty := cases[0]
	empty.Changes = []Change{}
	many := cases[0]
	for len(many.Changes) < 5000 {
		many.Changes = append(many.Changes, cases[0].Changes...)
	}
	cases = append(cases, tricky, none, empty, many)

	for i, e := range cases {
		want, err := MarshalLine(e)
		if err != nil {
			t.Fatal(err)
		}
		var got bytes.Buffer
		n, err := WriteLine(&got, e)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if !bytes.Equal(got.Bytes(), want) || n != int64(len(want)) {
			t.Errorf("case %d: WriteLine wrote %d bytes, reported %d, MarshalLine made %d; equal: %v",
				i, got.Len(), n, len(want), bytes.Equal(got.Bytes(), want))
		}
	}
}
