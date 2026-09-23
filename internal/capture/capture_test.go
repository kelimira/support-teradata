package capture_test

import (
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/capture"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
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

// The key is INFERRED from the relation's own deletes, not guessed from a column
// name. Under replica identity DEFAULT a DELETE carries the primary key and
// nothing else, so the column set on a DELETE line IS the key.
func TestKeyIsLearnedFromDeletesRatherThanGuessed(t *testing.T) {
	// A key that is not called "id", which the previous version could not read.
	const stream = "0/100\t900\tBEGIN 900\n" +
		"0/110\t900\ttable public.sessions: INSERT: session_id[uuid]:'a1' note[text]:'x'\n" +
		"0/120\t900\ttable public.sessions: DELETE: session_id[uuid]:'a1'\n" +
		"0/130\t900\ttable public.sessions: INSERT: session_id[uuid]:'b2' note[text]:'y'\n" +
		"0/140\t900\tCOMMIT 900 (at 2026-08-21 10:00:00.000000+00)\n"

	got := parse(t, stream)
	if len(got) != 1 {
		t.Fatalf("parsed %d transactions", len(got))
	}

	for _, c := range got[0].Changes {
		if len(c.Key) != 1 {
			t.Errorf("%s seq %d: key is %v, want exactly session_id", c.Operation, c.Seq, c.Key)
			continue
		}
		v, ok := c.Key["session_id"]
		if !ok {
			t.Errorf("%s seq %d: key is %v, want session_id", c.Operation, c.Seq, c.Key)
			continue
		}
		if v == nil {
			t.Errorf("%s seq %d: session_id is null", c.Operation, c.Seq)
		}
	}

	// The INSERT BEFORE the delete must also be keyed: the second pass exists so
	// an insert that precedes the first delete is not left unkeyed.
	if first := got[0].Changes[0]; first.Operation != evidence.OpInsert || len(first.Key) != 1 {
		t.Errorf("the insert preceding the first delete has key %v; a single pass would "+
			"leave it unkeyed", first.Key)
	}
}

// A composite key is read whole. The previous version returned nothing for these,
// which silently disabled every key-shape feature on the relation.
func TestACompositeKeyIsLearnedWhole(t *testing.T) {
	const stream = "0/200\t901\tBEGIN 901\n" +
		"0/210\t901\ttable qw.cart_items: DELETE: cart_id[integer]:7 sku[text]:'abc'\n" +
		"0/220\t901\ttable qw.cart_items: INSERT: cart_id[integer]:7 sku[text]:'abc' qty[integer]:2\n" +
		"0/230\t901\tCOMMIT 901 (at 2026-08-21 10:00:01.000000+00)\n"

	for _, c := range parse(t, stream)[0].Changes {
		if len(c.Key) != 2 || c.Key["cart_id"] == nil || c.Key["sku"] == nil {
			t.Errorf("%s: key is %v, want both cart_id and sku", c.Operation, c.Key)
		}
	}
}

// A NON-key column called "id" was reported as a confident wrong key by the
// version this replaces. It must now be ignored in favour of what the deletes say.
func TestANonKeyColumnCalledIdIsNotMistakenForTheKey(t *testing.T) {
	const stream = "0/300\t902\tBEGIN 902\n" +
		"0/310\t902\ttable public.events: DELETE: event_id[bigint]:44\n" +
		"0/320\t902\ttable public.events: INSERT: event_id[bigint]:45 id[text]:'a external ref' payload[text]:'p'\n" +
		"0/330\t902\tCOMMIT 902 (at 2026-08-21 10:00:02.000000+00)\n"

	for _, c := range parse(t, stream)[0].Changes {
		if _, wrong := c.Key["id"]; wrong {
			t.Errorf("%s: took the column named id as the key (%v); the deletes say the key "+
				"is event_id, and a non-key column called id is exactly the case that "+
				"produced a confident wrong answer", c.Operation, c.Key)
		}
	}
}

// A relation that was never deleted from has no observable key. Absent, not
// guessed: absent means "not captured", which is the truth, and the comparison
// stage already refuses to score a feature whose inputs were not observed.
func TestAnUnobservedKeyIsLeftAbsent(t *testing.T) {
	const stream = "0/400\t903\tBEGIN 903\n" +
		"0/410\t903\ttable public.audit_log: INSERT: id[bigint]:1 note[text]:'n'\n" +
		"0/420\t903\tCOMMIT 903 (at 2026-08-21 10:00:03.000000+00)\n"

	c := parse(t, stream)[0].Changes[0]
	if len(c.Key) != 0 {
		t.Errorf("key is %v; no delete revealed this relation's key, so it is not "+
			"observable and must be absent rather than plausible", c.Key)
	}
}

// A relation that is only ever UPDATED still has to produce a key, because the
// envelope contract requires one on every update and rejects the transaction
// otherwise. Absent is a valid answer for an insert and is not one here.
//
// This is the regression the delete-based inference introduced: measured on the
// capture path's own workload, qw.invoices takes 120 updates and zero deletes,
// so nothing revealed its key and all 120 transactions were refused -- aborting
// scripts/workload.sh, the documented route in design/testing.md 8.2.1.
func TestAnUpdateOnlyRelationStillProducesAKey(t *testing.T) {
	const stream = "0/500\t904\tBEGIN 904\n" +
		"0/510\t904\ttable qw.invoices: UPDATE: id[bigint]:2 account_id[bigint]:3 total[numeric]:3\n" +
		"0/520\t904\tCOMMIT 904 (at 2026-08-21 10:00:04.000000+00)\n"

	envs := parse(t, stream)
	if len(envs) != 1 {
		t.Fatalf("parsed %d transactions, want 1; an update with no recoverable key was "+
			"rejected by the contract and the whole transaction discarded", len(envs))
	}
	c := envs[0].Changes[0]
	if len(c.Key) != 1 || c.Key["id"] == nil {
		t.Errorf("key is %v, want the last-resort id; the contract requires a key on every "+
			"update", c.Key)
	}
	if err := envs[0].Validate(); err != nil {
		t.Errorf("the captured transaction does not satisfy the contract: %v", err)
	}
}

// The fallback is a LAST resort: where deletes reveal the real key, it must not
// be used, even on a relation that also has an `id` column.
func TestTheLastResortNeverBeatsAnObservedKey(t *testing.T) {
	const stream = "0/600\t905\tBEGIN 905\n" +
		"0/610\t905\ttable public.events: DELETE: event_id[bigint]:44\n" +
		"0/620\t905\ttable public.events: UPDATE: event_id[bigint]:45 id[text]:'a external ref'\n" +
		"0/630\t905\tCOMMIT 905 (at 2026-08-21 10:00:05.000000+00)\n"

	for _, c := range parse(t, stream)[0].Changes {
		if c.Operation != evidence.OpUpdate {
			continue
		}
		if _, wrong := c.Key["id"]; wrong {
			t.Errorf("the update took the column named id (%v) although the deletes revealed "+
				"event_id; the fallback must only apply where nothing is observable", c.Key)
		}
		if c.Key["event_id"] == nil {
			t.Errorf("the update's key is %v, want event_id from the deletes", c.Key)
		}
	}
}
