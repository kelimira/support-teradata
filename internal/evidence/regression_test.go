package evidence

import (
	"bytes"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Every test here exists because a mutation survived the suite, or because a
// path silently lost or corrupted evidence. Each names the defect it guards.

// --- identity -------------------------------------------------------------

// A colon inside source_id or lineage made the join ambiguous, so two different
// transactions produced the same id and the second was dropped as a duplicate.
// "host:port" is the obvious thing to type into a source id.
func TestIdentityPartsRejectTheSeparator(t *testing.T) {
	cases := []struct {
		name   string
		field  string
		mutate func(*Envelope)
	}{
		{"colon in source id", "source_id", func(e *Envelope) { e.SourceID = "pg.example.com:5432" }},
		{"colon in lineage", "lineage", func(e *Envelope) { e.Lineage = "5432:1" }},
		{"hash in source id", "source_id", func(e *Envelope) { e.SourceID = "pg#1" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := base(0x100, "2026-08-19T14:00:00.000000Z")
			e.Changes = []Change{validDelete()}
			tc.mutate(&e)

			errs, ok := AsValidationErrors(e.Validate())
			if !ok {
				t.Fatalf("expected the separator to be rejected, got %v", e.Validate())
			}
			if !errs.Field(tc.field) {
				t.Errorf("expected an error on %s, got %v", tc.field, errs)
			}
		})
	}
}

// The exact collision, kept as a regression: these two are different
// transactions on different sources and must never share an identity.
func TestSeparatorCollisionIsUnreachable(t *testing.T) {
	a := base(0x100, "2026-08-19T14:00:00.000000Z")
	a.SourceID, a.Lineage = "pg.example.com:5432", "1"

	b := base(0x100, "2026-08-19T14:00:00.000000Z")
	b.SourceID, b.Lineage = "pg.example.com", "5432:1"

	if a.LogicalID() != b.LogicalID() {
		t.Skip("ids already differ; the validation rule is what keeps them apart")
	}
	// They collide as strings, which is exactly why both must be invalid.
	for _, e := range []Envelope{a, b} {
		if e.Validate() == nil {
			t.Errorf("%q / %q produced a colliding id and passed validation", e.SourceID, e.Lineage)
		}
	}
}

// Mutation that survived: LogicalID dropping SourceID entirely. Nothing used
// two different sources, so identity could stop depending on the source at all.
func TestIdentityDependsOnSource(t *testing.T) {
	a := base(0x100, "2026-08-19T14:00:00.000000Z")
	b := base(0x100, "2026-08-19T14:00:00.000000Z")
	b.SourceID = "prod-postgres-02"

	if a.LogicalID() == b.LogicalID() {
		t.Fatalf("two sources share an identity: %s", a.LogicalID())
	}
	if !strings.HasPrefix(a.LogicalID(), a.SourceID+IDSeparator) {
		t.Errorf("identity does not lead with the source: %s", a.LogicalID())
	}
}

// Mutation that survived: keying identity on Begin instead of Commit. Every
// fixture carried both, so nothing noticed.
func TestIdentityUsesCommitNotBegin(t *testing.T) {
	a := base(0x200, "2026-08-19T14:00:00.000000Z")
	b := base(0x300, "2026-08-19T14:00:00.000000Z")
	b.Begin = a.Begin // same begin, different commit

	if a.LogicalID() == b.LogicalID() {
		t.Fatal("identity is keyed on the begin position; two transactions collided")
	}
}

// Mutation that survived: dropping the fixed width. Ids are compared and sorted
// as strings, and %x would order 0x9 after 0x10.
func TestIdentityOrdinalIsFixedWidth(t *testing.T) {
	low := base(0x9, "2026-08-19T14:00:00.000000Z").LogicalID()
	high := base(0x10, "2026-08-19T14:00:00.000000Z").LogicalID()

	if !(low < high) {
		t.Errorf("ids do not sort by position as strings: %s should precede %s", low, high)
	}
}

// --- codec ----------------------------------------------------------------

// Two canonical envelopes that lost the newline between them read back as one,
// with no error: a whole transaction vanished.
func TestTrailingDataIsRejected(t *testing.T) {
	a, err := Marshal(base(0x100, "2026-08-19T14:00:01.000000Z"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := Marshal(base(0x200, "2026-08-19T14:00:02.000000Z"))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct{ name, input string }{
		{"two objects concatenated", string(a) + string(b)},
		{"object then garbage", string(a) + " !!!"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Unmarshal([]byte(tc.input)); err == nil {
				t.Error("trailing data was accepted; evidence would be silently dropped")
			}
		})
	}

	// The whole-file path is where it actually bites.
	if got, err := ReadNDJSON(strings.NewReader(string(a) + string(b) + "\n")); err == nil {
		t.Errorf("a concatenated line parsed to %d envelope(s) with no error", len(got))
	}
}

// encoding/json substitutes U+FFFD for invalid UTF-8 and returns no error, so a
// table name or a column value was recorded as something the database never
// held. No round-trip test could see it: the corruption happens on the first
// write, upstream of every comparison.
func TestInvalidUTF8IsRejected(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Change)
	}{
		{"table name", func(c *Change) { c.Table = "caf\xe9" }},
		{"column name", func(c *Change) { c.Key = map[string]*string{"i\xffd": strPtr("1")} }},
		{"column value", func(c *Change) { c.Key = map[string]*string{"id": strPtr("\xff\xfe binary")} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := base(0x100, "2026-08-19T14:00:00.000000Z")
			c := validDelete()
			tc.mutate(&c)
			e.Changes = []Change{c}

			if e.Validate() == nil {
				t.Error("invalid UTF-8 was accepted; it would be silently replaced on the wire")
			}
		})
	}
}

// --- timestamp ------------------------------------------------------------

// A null commit time deserialized to year 1 and marshalled back as a date, so
// the bytes did not round trip. Commit time is the ordering authority.
func TestNullCommitTimeIsRejected(t *testing.T) {
	if _, err := Unmarshal([]byte(`{"schema_version":"1","commit_time":null}`)); err == nil {
		t.Error("a null commit time was accepted")
	}
}

// Mutation that survived: dropping truncation, and dropping UTC normalisation.
// Timestamp is a defined type, so Timestamp(t) bypasses the constructor.
func TestTimestampNormalisesHowoverItWasBuilt(t *testing.T) {
	zone := time.FixedZone("UTC+5", 5*60*60)
	raw := time.Date(2026, 8, 19, 19, 32, 7, 412999999, zone)

	for name, ts := range map[string]Timestamp{
		"via constructor":       NewTimestamp(raw),
		"via direct conversion": Timestamp(raw),
	} {
		t.Run(name, func(t *testing.T) {
			got := ts.String()
			if got != "2026-08-19T14:32:07.412999Z" {
				t.Errorf("rendered %q; expected UTC truncated to microseconds", got)
			}
		})
	}
}

// --- validation -----------------------------------------------------------

// A verdict that flips across the wire means capture and replay are checking
// different things. An empty non-nil map is dropped by omitempty.
func TestValidityIsStableAcrossTheWire(t *testing.T) {
	e := base(0x100, "2026-08-19T14:00:00.000000Z")
	e.Changes = []Change{{
		Seq: 0, Operation: OpTruncate, Schema: "public", Table: "sessions",
		Key: map[string]*string{}, // empty, non-nil
	}}

	before := e.Validate()
	encoded, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	after := decoded.Validate()

	if (before == nil) != (after == nil) {
		t.Errorf("validity changed across serialization: before=%v after=%v", before, after)
	}
}

func TestOperationsRequireTheirEvidence(t *testing.T) {
	cases := []struct {
		name   string
		field  string
		change Change
	}{
		{"update without a key", "changes[0].key", Change{
			Seq: 0, Operation: OpUpdate, Schema: "public", Table: "orders",
			New: map[string]*string{"id": strPtr("1")}}},
		{"delete without a key", "changes[0].key", Change{
			Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders"}},
		{"insert with no row", "changes[0].new", Change{
			Seq: 0, Operation: OpInsert, Schema: "public", Table: "orders"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := base(0x100, "2026-08-19T14:00:00.000000Z")
			e.Changes = []Change{tc.change}
			errs, ok := AsValidationErrors(e.Validate())
			if !ok {
				t.Fatal("expected rejection")
			}
			if !errs.Field(tc.field) {
				t.Errorf("expected an error on %s, got %v", tc.field, errs)
			}
		})
	}
}

// schema_version was checked for non-emptiness only, so any string passed.
func TestSchemaVersionIsCheckedForContent(t *testing.T) {
	e := base(0x100, "2026-08-19T14:00:00.000000Z")
	e.Changes = []Change{validDelete()}
	e.SchemaVersion = "999"

	errs, ok := AsValidationErrors(e.Validate())
	if !ok || !errs.Field("schema_version") {
		t.Errorf("an unknown schema version was accepted")
	}
}

// --- helpers --------------------------------------------------------------

func strPtr(s string) *string { return &s }

func validDelete() Change {
	return Change{
		Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders",
		Key: map[string]*string{"id": strPtr("1")},
	}
}

// --- line limit -----------------------------------------------------------

// bigEnvelope builds a transaction with many changes, which is what a mass
// deletion actually looks like on the wire.
func bigEnvelope(changes int) Envelope {
	e := base(0x100, "2026-08-19T14:00:00.000000Z")
	e.Changes = make([]Change, changes)
	for i := range e.Changes {
		id := strconv.Itoa(i)
		e.Changes[i] = Change{
			Seq: i, Operation: OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": &id},
		}
	}
	return e
}

// A file that was written but cannot be read back is evidence lost after the
// fact. The scanner error path was untested before, which made it one careless
// edit away from silent truncation.
func TestOversizeTransactionIsAnActionableError(t *testing.T) {
	line, err := Marshal(bigEnvelope(2000))
	if err != nil {
		t.Fatal(err)
	}

	limit := len(line) / 2
	_, err = ReadNDJSON(bytes.NewReader(append(line, '\n')), WithMaxLineBytes(limit))
	if err == nil {
		t.Fatal("an oversize transaction was read without complaint")
	}
	for _, want := range []string{"line 1", strconv.Itoa(limit), "WithMaxLineBytes"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q so it is actionable, got: %v", want, err)
		}
	}
}

// The same transaction must read back once the limit allows it, or the limit is
// hiding a different defect.
func TestLargeTransactionRoundTripsWithinTheLimit(t *testing.T) {
	original := bigEnvelope(2000)
	line, err := Marshal(original)
	if err != nil {
		t.Fatal(err)
	}

	got, err := ReadNDJSON(bytes.NewReader(append(line, '\n')), WithMaxLineBytes(len(line)*2))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("read %d envelopes, expected 1", len(got))
	}
	if n := len(got[0].Changes); n != 2000 {
		t.Errorf("read %d changes, expected 2000", n)
	}
	again, err := Marshal(got[0])
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(line, again) {
		t.Error("a large transaction did not round trip byte-identically")
	}
}

// The default has to be large enough for the event this product exists to
// record. If it is not, the product cannot replay its own flagship case.
func TestDefaultLimitHoldsARealisticMassDeletion(t *testing.T) {
	line, err := Marshal(bigEnvelope(100_000))
	if err != nil {
		t.Fatal(err)
	}
	if len(line) > DefaultMaxLineBytes {
		t.Fatalf("a 100,000 row deletion is %d bytes, past the %d byte default; "+
			"the default cannot hold a realistic mass deletion", len(line), DefaultMaxLineBytes)
	}
	if _, err := ReadNDJSON(bytes.NewReader(append(line, '\n'))); err != nil {
		t.Fatalf("a 100,000 row deletion did not read back at the default limit: %v", err)
	}
}
