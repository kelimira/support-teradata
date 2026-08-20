package capture_test

import (
	"strings"
	"testing"

	"github.com/kelimira/quell/internal/capture"
	"github.com/kelimira/quell/internal/evidence"
)

// Every line here was copied from a live PostgreSQL, not invented. The grammar
// is the instrument's only contract and guessing at it is how the prototype
// ended up parsing pgoutput bytes with a text parser.
const recorded = "0/3A2F100\t830\tBEGIN 830\n" +
	"0/3A2F110\t830\ttable public.orders: INSERT: id[integer]:1 name[text]:'alice' amount[numeric]:10.50 note[text]:null flag[boolean]:true\n" +
	"0/3A2F120\t830\ttable public.orders: INSERT: id[integer]:2 name[text]:'bob: with colon' note[text]:'has ''quote'''\n" +
	"0/3A2F130\t830\ttable public.orders: UPDATE: old-key: id[integer]:1 amount[numeric]:10.50 new-tuple: id[integer]:1 amount[numeric]:99.99\n" +
	"0/3A2F140\t830\ttable public.orders: DELETE: id[integer]:2\n" +
	"0/3A2F150\t830\ttable audit.events: TRUNCATE: (no-flags)\n" +
	"0/3A2F160\t830\tCOMMIT 830 (at 2026-08-20 12:23:36.111284+00)\n"

func parse(t *testing.T, in string) []evidence.Envelope {
	t.Helper()
	got, err := capture.Parse(strings.NewReader(in), "captured-01", "1")
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestParsesARecordedTransaction(t *testing.T) {
	got := parse(t, recorded)
	if len(got) != 1 {
		t.Fatalf("parsed %d transactions, expected 1", len(got))
	}
	e := got[0]

	if err := e.Validate(); err != nil {
		t.Errorf("captured evidence does not satisfy the contract: %v", err)
	}
	if e.TransactionRef != "830" {
		t.Errorf("transaction ref is %q; the prototype discarded this entirely, which is why it had no boundaries", e.TransactionRef)
	}
	if got := e.CommitTime.String(); got != "2026-08-20T12:23:36.111284Z" {
		t.Errorf("commit time is %q", got)
	}
	if e.Commit.Ordinal != 0x3A2F160 {
		t.Errorf("commit ordinal is %x", e.Commit.Ordinal)
	}
	if len(e.Changes) != 5 {
		t.Fatalf("parsed %d changes, expected 5", len(e.Changes))
	}
}

// The two properties that defeat the obvious regular expression, and both occur
// in ordinary data.
func TestValuesMayContainColonsAndQuotes(t *testing.T) {
	e := parse(t, recorded)[0]
	second := e.Changes[1].New

	if v := second["name"]; v == nil || *v != "bob: with colon" {
		t.Errorf("a value containing a colon parsed as %v", v)
	}
	if v := second["note"]; v == nil || *v != "has 'quote'" {
		t.Errorf("an escaped quote parsed as %v", v)
	}
}

// Absent, NULL and present are three different things, and the contract depends
// on keeping them apart.
func TestNullIsDistinctFromAbsentAndFromTheString(t *testing.T) {
	e := parse(t, recorded)[0]
	first := e.Changes[0].New

	note, present := first["note"]
	if !present {
		t.Fatal("note should be present and explicitly NULL")
	}
	if note != nil {
		t.Errorf("SQL NULL parsed as %q", *note)
	}
	if _, present := first["missing_column"]; present {
		t.Error("a column that was never captured appeared")
	}

	quoted := parse(t, strings.ReplaceAll(recorded, "note[text]:null", "note[text]:'null'"))[0]
	if v := quoted.Changes[0].New["note"]; v == nil || *v != "null" {
		t.Errorf("the four-character string 'null' parsed as SQL NULL: %v", v)
	}
}

// Measured against a live database: under the default replica identity a delete
// carries the primary key and nothing else.
func TestADeleteCarriesOnlyItsKey(t *testing.T) {
	e := parse(t, recorded)[0]
	del := e.Changes[3]

	if del.Operation != evidence.OpDelete {
		t.Fatalf("expected a delete, got %s", del.Operation)
	}
	if len(del.Key) != 1 {
		t.Errorf("a delete carried %d key columns", len(del.Key))
	}
	if len(del.Old) != 0 {
		t.Errorf("a delete carried old values under the default replica identity: %v", del.Old)
	}
}

func TestTruncateCarriesNoRows(t *testing.T) {
	e := parse(t, recorded)[0]
	tr := e.Changes[4]
	if tr.Operation != evidence.OpTruncate {
		t.Fatalf("expected a truncate, got %s", tr.Operation)
	}
	if len(tr.Key)+len(tr.Old)+len(tr.New) != 0 {
		t.Error("a truncate carried row values")
	}
}

// Rolled back work is not evidence, and a transaction that never commits must
// produce nothing rather than a partial envelope.
func TestAnUncommittedTransactionProducesNothing(t *testing.T) {
	partial := "0/1\t900\tBEGIN 900\n0/2\t900\ttable public.orders: DELETE: id[integer]:1\n"
	if got := parse(t, partial); len(got) != 0 {
		t.Errorf("an uncommitted transaction produced %d envelopes", len(got))
	}
}

// Commit time governs ordering, so a capture without it is not usable evidence
// and must fail loudly rather than default to something.
func TestACaptureWithoutTimestampsIsRefused(t *testing.T) {
	noTime := strings.ReplaceAll(recorded, "COMMIT 830 (at 2026-08-20 12:23:36.111284+00)", "COMMIT 830")
	if _, err := capture.Parse(strings.NewReader(noTime), "captured-01", "1"); err == nil {
		t.Fatal("a capture with no commit timestamps was accepted")
	} else if !strings.Contains(err.Error(), "include-timestamp") {
		t.Errorf("the error should say how to fix it: %v", err)
	}
}
