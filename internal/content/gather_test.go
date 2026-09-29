package content

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// window builds one committed transaction that updates n rows, giving each
// named column the value its function returns.
func window(t *testing.T, n int, cols map[string]func(i int) string) []evidence.Envelope {
	t.Helper()
	ts, err := evidence.NewTimestampFromLayout("2026-09-02T10:00:00.000000Z")
	if err != nil {
		t.Fatal(err)
	}
	e := evidence.Envelope{
		SchemaVersion: evidence.SchemaVersion, SourceID: "s", SourceType: evidence.SourcePostgreSQL,
		Lineage: "1", TransactionRef: "1",
		Begin:  evidence.Position{Raw: "0/10", Ordinal: 16},
		Commit: evidence.Position{Raw: "0/20", Ordinal: 32}, CommitTime: ts,
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprint(i)
		ch := evidence.Change{
			Seq: i, Operation: evidence.OpUpdate, Schema: "qw", Table: "invoices",
			Key: map[string]*string{"id": &id},
			New: map[string]*string{"id": &id},
		}
		for name, fn := range cols {
			v := fn(i)
			ch.New[name] = &v
		}
		e.Changes = append(e.Changes, ch)
	}
	return []evidence.Envelope{e}
}

func find(bs []Blob, column string) *Blob {
	for i := range bs {
		if bs[i].Column == column {
			return &bs[i]
		}
	}
	return nil
}

// GATE 2. A column too small for any analyser to judge is not sent at all --
// the round trip and the customer's data leaving buy an answer that cannot
// arrive.
func TestAColumnTooSmallToJudgeIsNotSent(t *testing.T) {
	envs := window(t, 4, map[string]func(int) string{
		"memo": func(i int) string { return "short" },
	})
	if got := Gather(envs, 2048, 65536); len(got) != 0 {
		t.Errorf("a window holding %d bytes was sent for analysis: %+v", 4*5, got)
	}
	// The same column, past the gate, is sent.
	envs = window(t, 400, map[string]func(int) string{
		"memo": func(i int) string { return strings.Repeat("x", 64) },
	})
	if got := Gather(envs, 2048, 65536); find(got, "memo") == nil {
		t.Errorf("a column holding 25 KB was not sent: %+v", got)
	}
}

// GATE 1. A window that deleted rows has no new values to look at, and must
// not produce a blob -- there is nothing to classify and nothing should leave.
func TestADeletionSendsNothing(t *testing.T) {
	envs := window(t, 400, map[string]func(int) string{
		"memo": func(i int) string { return strings.Repeat("x", 64) },
	})
	for i := range envs[0].Changes {
		envs[0].Changes[i].Operation = evidence.OpDelete
		envs[0].Changes[i].Old = envs[0].Changes[i].New
		envs[0].Changes[i].New = nil
	}
	if got := Gather(envs, 2048, 65536); len(got) != 0 {
		t.Errorf("a window that only deleted produced %d blob(s): %+v", len(got), got)
	}
}

// THE VALUES ARE SAMPLED ACROSS THE WINDOW, not taken from the front. An
// analyser reads a bounded prefix, so a blob built in row order would let an
// attacker who leaves the first rows alone hide behind them. This is the test
// that fails if the stride is ever dropped for a simple truncation.
func TestTheSampleSpansTheWholeWindowNotItsStart(t *testing.T) {
	// 4,000 rows: the first quarter untouched, the rest encrypted.
	envs := window(t, 4000, map[string]func(int) string{
		"memo": func(i int) string {
			if i < 1000 {
				return "Net 30. Warehouse 7. PO 41. Contact accounts payable...."
			}
			return "ENCRYPTED TAIL " + strings.Repeat("Z", 41)
		},
	})
	b := find(Gather(envs, 2048, 65536), "memo")
	if b == nil {
		t.Fatal("no blob for memo")
	}
	if !b.Sampled {
		t.Fatalf("the window holds far more than the cap and was not marked sampled: %+v", *b)
	}
	if b.Bytes > 65536 {
		t.Errorf("blob is %d bytes, above the cap", b.Bytes)
	}
	if !strings.Contains(string(b.data), "ENCRYPTED TAIL") {
		t.Error("the sample carries none of the rewritten tail; an attacker who left the first rows alone would be invisible")
	}
	if !strings.Contains(string(b.data), "Net 30") {
		t.Error("the sample carries none of the head either, so it is not spanning the window")
	}
}

// \xHEX IS DECODED FIRST, and this is the difference between seeing the
// plainest form of the attack and missing it. PostgreSQL renders a binary
// column that way and Quell renders any non-UTF-8 value that way, so raw
// ciphertext always arrives hex-encoded -- as sixteen distinct symbols, which
// reads as LESS random than ordinary prose.
func TestBinaryValuesAreDecodedBeforeTheyAreSent(t *testing.T) {
	payload := strings.Repeat("\xde\xad\xbe\xef", 16) // 64 bytes
	envs := window(t, 400, map[string]func(int) string{
		"scan": func(i int) string { return `\x` + hex.EncodeToString([]byte(payload)) },
	})
	b := find(Gather(envs, 2048, 65536), "scan")
	if b == nil {
		t.Fatal("no blob for scan")
	}
	if !b.Decoded {
		t.Error("a hex-rendered column was not reported as decoded")
	}
	if strings.Contains(string(b.data), `\x`) {
		t.Error("the blob still carries the hex rendering, which is the form an analyser cannot see through")
	}
	if !strings.Contains(string(b.data), payload) {
		t.Error("the decoded bytes are not the bytes the database holds")
	}
}

// Replay must produce the same bytes, so nothing in the sampling may draw a
// random number. Two runs over one window agree exactly.
func TestGatheringIsDeterministic(t *testing.T) {
	envs := window(t, 2000, map[string]func(int) string{
		"memo": func(i int) string { return fmt.Sprintf("row %d %s", i, strings.Repeat("y", 40)) },
		"note": func(i int) string { return strings.Repeat("n", 48) },
	})
	a, b := Gather(envs, 2048, 65536), Gather(envs, 2048, 65536)
	if len(a) != len(b) || len(a) != 2 {
		t.Fatalf("expected two columns both times, got %d and %d", len(a), len(b))
	}
	for i := range a {
		if a[i].Relation != b[i].Relation || a[i].Column != b[i].Column {
			t.Fatalf("the manifest order changed between runs: %v then %v", a[i], b[i])
		}
		if string(a[i].data) != string(b[i].data) {
			t.Errorf("%s.%s produced different bytes on a second run", a[i].Relation, a[i].Column)
		}
	}
}

// A primary key passes both gates on any large window -- it is present on every
// row and adds up -- and is worthless to classify: ciphertext in a key would be
// a different row, not a rewritten one. It must not leave.
func TestTheRowKeyIsNotSentForAnalysis(t *testing.T) {
	envs := window(t, 2000, map[string]func(int) string{
		"memo": func(i int) string { return strings.Repeat("m", 48) },
	})
	got := Gather(envs, 2048, 65536)
	if find(got, "id") != nil {
		t.Error("the primary key was gathered and would be sent to an analyser")
	}
	if find(got, "memo") == nil {
		t.Errorf("the rewritten column was not gathered: %+v", got)
	}

	// REPLICA IDENTITY FULL marks every column as identity. Skipping key
	// columns there would skip the whole row, so the rule must not apply.
	for i := range envs[0].Changes {
		envs[0].Changes[i].KeyIsWholeRow = true
		envs[0].Changes[i].Key = envs[0].Changes[i].New
	}
	if find(Gather(envs, 2048, 65536), "memo") == nil {
		t.Error("under REPLICA IDENTITY FULL every column counted as key and nothing was gathered")
	}
}

// BASE64 IS DECODED TOO, and the reason is the window rather than the value.
// A single encoded value looks random enough; concatenated, base64's padding
// leaves an "=" at a fixed stride and an analyser's pattern tests correctly
// call that regular. Measured on the real thing: 5,000 encrypted names read
// 100.65% entropy and still classified NOT ENCRYPTED.
func TestBase64ValuesAreDecodedBeforeTheyAreSent(t *testing.T) {
	// 64 random bytes is not a multiple of three, so every value ends "==".
	envs := window(t, 800, map[string]func(int) string{
		"name": func(i int) string {
			b := make([]byte, 64)
			for j := range b {
				b[j] = byte((i*7 + j*31) % 251)
			}
			// Wrapped at 76 characters, the way PostgreSQL's own
			// encode(bytea,'base64') writes it and the way every MIME
			// encoder does. A decoder that does not expect the line break
			// rejects real ciphertext.
			enc := base64.StdEncoding.EncodeToString(b)
			return enc[:76] + "\n" + enc[76:]
		},
	})
	b := find(Gather(envs, 2048, 65536), "name")
	if b == nil {
		t.Fatal("no blob for name")
	}
	if !b.Decoded {
		t.Error("a base64 column was not decoded")
	}
	if strings.Contains(string(b.data), "==") {
		t.Error("the blob still carries base64 padding, which is the regularity an analyser reports as not-random")
	}
}

// The strict guards matter more than the decode: a wrong decode turns a
// readable column into bytes, and a reader would never know. Ordinary business
// text, short codes and identifiers must all pass through untouched.
func TestOrdinaryTextIsNeverMistakenForBase64(t *testing.T) {
	for name, value := range map[string]string{
		"prose":      "Payment terms net 30. Delivery to warehouse 7.",
		"short code": "GBP",
		"identifier": "cust-4471",
		"timestamp":  "2026-09-02 10:00:00+00",
		"json":       `{"sku":"A1","qty":4}`,
	} {
		envs := window(t, 900, map[string]func(int) string{"c": func(int) string { return value }})
		b := find(Gather(envs, 2048, 65536), "c")
		if b == nil {
			t.Fatalf("%s: no blob", name)
		}
		if b.Decoded {
			t.Errorf("%s: %q was decoded as base64, replacing a readable column with bytes", name, value)
		}
		if !strings.Contains(string(b.data), value) {
			t.Errorf("%s: the value did not survive intact", name)
		}
	}
}
