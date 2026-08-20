package evidence

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the golden fixtures in testdata/envelopes")

const fixtureDir = "../../testdata/envelopes"

func ptr(s string) *string { return &s }

func at(s string) Timestamp {
	t, err := time.Parse(TimestampLayout, s)
	if err != nil {
		panic(err)
	}
	return NewTimestamp(t)
}

// lsn renders an ordinal the way PostgreSQL does.
//
// A fixture whose raw position disagrees with its ordinal is worse than
// cosmetic: docs/design/evidence.md 6.1 says raw is what gets handed back to the engine, so
// a golden example carrying a mismatched pair teaches the wrong thing to every
// decoder written against it.
func lsn(ordinal uint64) string {
	return fmt.Sprintf("%X/%X", ordinal>>32, ordinal&0xFFFFFFFF)
}

// base returns an envelope with the engine-neutral fields filled in. Scenarios
// vary only what they are about, so a diff between two fixtures shows the
// scenario rather than the boilerplate.
func base(ordinal uint64, commit string) Envelope {
	// Guard the unsigned arithmetic: a small ordinal would wrap and produce a
	// begin position after the commit.
	begin := ordinal
	if ordinal > 0x70 {
		begin = ordinal - 0x70
	}
	return Envelope{
		SchemaVersion:  SchemaVersion,
		SourceID:       "prod-postgres-01",
		SourceType:     SourcePostgreSQL,
		Lineage:        "1",
		TransactionRef: "8471",
		Begin:          Position{Raw: lsn(begin), Ordinal: begin},
		Commit:         Position{Raw: lsn(ordinal), Ordinal: ordinal},
		CommitTime:     at(commit),
		Actor:          Actor{}, // unobserved, and it stays that way
	}
}

// scenarios are the structural cases the contract has to survive. They are not
// the behavioural corpus — that arrives with the rules and lives elsewhere.
func scenarios() map[string][]Envelope {
	s := map[string][]Envelope{}

	e := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
	e.Changes = []Change{{
		Seq: 0, Operation: OpInsert, Schema: "public", Table: "orders", RelationOID: 16411,
		Key: map[string]*string{"id": ptr("1")},
		New: map[string]*string{"id": ptr("1"), "customer": ptr("acme"), "amount": ptr("199.00")},
	}}
	s["insert_single"] = []Envelope{e}

	e = base(0x3A2F180, "2026-08-19T14:32:08.100000Z")
	e.Changes = []Change{{
		Seq: 0, Operation: OpUpdate, Schema: "public", Table: "orders", RelationOID: 16411,
		Key: map[string]*string{"id": ptr("1")},
		Old: map[string]*string{"id": ptr("1"), "amount": ptr("199.00")},
		New: map[string]*string{"id": ptr("1"), "amount": ptr("249.00")},
	}}
	s["update_single"] = []Envelope{e}

	e = base(0x3A2F200, "2026-08-19T14:32:09.000000Z")
	e.Changes = []Change{{
		Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders", RelationOID: 16411,
		Key: map[string]*string{"id": ptr("1")},
		Old: map[string]*string{"id": ptr("1"), "amount": ptr("249.00")},
	}}
	s["delete_single"] = []Envelope{e}

	// One statement, many rows: the case the prototype got wrong by counting
	// events and calling them rows.
	e = base(0x3A2F300, "2026-08-19T14:33:00.000000Z")
	for i := 0; i < 4; i++ {
		id := string(rune('1' + i))
		e.Changes = append(e.Changes, Change{
			Seq: i, Operation: OpDelete, Schema: "public", Table: "orders", RelationOID: 16411,
			Key: map[string]*string{"id": ptr(id)},
			Old: map[string]*string{"id": ptr(id)},
		})
	}
	s["delete_multirow"] = []Envelope{e}

	e = base(0x3A2F400, "2026-08-19T14:34:00.000000Z")
	e.Changes = []Change{
		{Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders", RelationOID: 16411,
			Key: map[string]*string{"id": ptr("9")}},
		{Seq: 1, Operation: OpDelete, Schema: "public", Table: "order_lines", RelationOID: 16418,
			Key: map[string]*string{"id": ptr("31")}},
		{Seq: 2, Operation: OpInsert, Schema: "audit", Table: "events", RelationOID: 16425,
			New: map[string]*string{"id": ptr("77"), "kind": ptr("purge")}},
	}
	s["multi_table"] = []Envelope{e}

	// TRUNCATE is table-level: no key, no old, no new.
	e = base(0x3A2F500, "2026-08-19T14:35:00.000000Z")
	e.Changes = []Change{
		{Seq: 0, Operation: OpTruncate, Schema: "public", Table: "sessions", RelationOID: 16430},
	}
	s["truncate"] = []Envelope{e}

	// Three states that must stay distinct: value present, value SQL NULL, and
	// value not captured at all (absent key, explained by a warning).
	e = base(0x3A2F600, "2026-08-19T14:36:00.000000Z")
	e.Changes = []Change{{
		Seq: 0, Operation: OpUpdate, Schema: "public", Table: "documents", RelationOID: 16440,
		Key: map[string]*string{"id": ptr("5")},
		Old: map[string]*string{"id": ptr("5"), "title": ptr("draft"), "reviewed_by": nil},
		New: map[string]*string{"id": ptr("5"), "title": ptr("final <b>v2</b>"), "reviewed_by": ptr("qa")},
		Warnings: []Warning{
			{Code: WarnUnchangedTOAST, Detail: "body was not transmitted because it did not change"},
		},
	}}
	s["null_and_unchanged_toast"] = []Envelope{e}

	// The same committed transaction delivered twice. Two lines, one identity.
	dup := base(0x3A2F700, "2026-08-19T14:37:00.000000Z")
	dup.Changes = []Change{{
		Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders", RelationOID: 16411,
		Key: map[string]*string{"id": ptr("12")},
	}}
	s["duplicate_delivery"] = []Envelope{dup, dup}

	return s
}

func TestGoldenFixtures(t *testing.T) {
	for name, envelopes := range scenarios() {
		t.Run(name, func(t *testing.T) {
			for i, e := range envelopes {
				if err := e.Validate(); err != nil {
					t.Fatalf("scenario envelope %d is itself invalid: %v", i, err)
				}
			}

			var buf bytes.Buffer
			if err := WriteNDJSON(&buf, envelopes); err != nil {
				t.Fatalf("write: %v", err)
			}
			path := filepath.Join(fixtureDir, name+".ndjson")

			if *update {
				if err := os.MkdirAll(fixtureDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
					t.Fatal(err)
				}
				t.Logf("updated %s", path)
				return
			}

			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("%v (run: go test ./internal/evidence -update)", err)
			}
			if !bytes.Equal(want, buf.Bytes()) {
				t.Errorf("golden mismatch for %s\n--- on disk ---\n%s\n--- produced ---\n%s",
					path, want, buf.Bytes())
			}
		})
	}
}

// TestGoldenRoundTripIsByteIdentical is the fitness function in miniature.
// Reading a fixture and writing it back must reproduce the file exactly, or
// replay cannot be byte-stable and nothing downstream can be either.
func TestGoldenRoundTripIsByteIdentical(t *testing.T) {
	entries, err := os.ReadDir(fixtureDir)
	if err != nil {
		t.Fatalf("%v (run: go test ./internal/evidence -update)", err)
	}

	checked := 0
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".ndjson" {
			continue
		}
		checked++
		t.Run(entry.Name(), func(t *testing.T) {
			path := filepath.Join(fixtureDir, entry.Name())
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			envelopes, err := ReadNDJSON(bytes.NewReader(original))
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			var buf bytes.Buffer
			if err := WriteNDJSON(&buf, envelopes); err != nil {
				t.Fatalf("write: %v", err)
			}
			if !bytes.Equal(original, buf.Bytes()) {
				t.Errorf("round trip changed bytes\n--- before ---\n%s\n--- after ---\n%s",
					original, buf.Bytes())
			}
		})
	}

	// A pass over zero files is not a pass.
	if checked == 0 {
		t.Fatal("no fixtures found; this test proved nothing")
	}
	if want := len(scenarios()); checked != want {
		t.Errorf("checked %d fixtures, expected %d scenarios on disk", checked, want)
	}
}
