package evidence

import "testing"

// Each case names the field it expects to be reported. Assertions are on the
// field rather than the message so wording stays free to improve.
func TestValidateReportsTheOffendingField(t *testing.T) {
	valid := func() Envelope {
		e := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
		e.Changes = []Change{{
			Seq: 0, Operation: OpDelete, Schema: "public", Table: "orders",
			Key: map[string]*string{"id": ptr("1")},
		}}
		return e
	}

	if err := valid().Validate(); err != nil {
		t.Fatalf("the baseline envelope must be valid, got: %v", err)
	}

	cases := []struct {
		name   string
		field  string
		break_ func(*Envelope)
	}{
		{"missing schema version", "schema_version", func(e *Envelope) { e.SchemaVersion = "" }},
		{"missing source id", "source_id", func(e *Envelope) { e.SourceID = "" }},
		{"missing source type", "source_type", func(e *Envelope) { e.SourceType = "" }},
		{"unknown source type", "source_type", func(e *Envelope) { e.SourceType = "cassandra" }},
		{"missing lineage", "lineage", func(e *Envelope) { e.Lineage = "" }},
		{"missing commit time", "commit_time", func(e *Envelope) { e.CommitTime = Timestamp{} }},
		{"commit precedes begin", "commit", func(e *Envelope) { e.Commit.Ordinal = e.Begin.Ordinal - 1 }},

		{"actor username blank", "actor.username", func(e *Envelope) { e.Actor.Username = ptr("") }},
		{"actor address blank", "actor.client_addr", func(e *Envelope) { e.Actor.ClientAddr = ptr("") }},
		{"actor application blank", "actor.application", func(e *Envelope) { e.Actor.Application = ptr("") }},

		{"sequence does not start at zero", "changes[0].seq", func(e *Envelope) { e.Changes[0].Seq = 1 }},
		{"missing operation", "changes[0].operation", func(e *Envelope) { e.Changes[0].Operation = "" }},
		{"unknown operation", "changes[0].operation", func(e *Envelope) { e.Changes[0].Operation = "MERGE" }},
		{"missing table", "changes[0].table", func(e *Envelope) { e.Changes[0].Table = "" }},
		{"missing schema", "changes[0].schema", func(e *Envelope) { e.Changes[0].Schema = "" }},

		{"insert carries a prior row", "changes[0].old", func(e *Envelope) {
			e.Changes[0].Operation = OpInsert
			e.Changes[0].Old = map[string]*string{"id": ptr("1")}
		}},
		{"delete carries a resulting row", "changes[0].new", func(e *Envelope) {
			e.Changes[0].New = map[string]*string{"id": ptr("1")}
		}},
		{"truncate carries row values", "changes[0].operation", func(e *Envelope) {
			e.Changes[0].Operation = OpTruncate
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := valid()
			tc.break_(&e)

			err := e.Validate()
			if err == nil {
				t.Fatalf("expected %s to be rejected", tc.field)
			}
			errs, ok := AsValidationErrors(err)
			if !ok {
				t.Fatalf("expected ValidationErrors, got %T", err)
			}
			if !errs.Field(tc.field) {
				t.Errorf("expected an error on %q, got: %v", tc.field, err)
			}
		})
	}
}

// A capture bug usually produces several problems at once. Reporting one at a
// time turns a single fix into several round trips.
func TestValidateReportsEveryProblem(t *testing.T) {
	e := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
	e.SourceID = ""
	e.Lineage = ""
	e.Actor.Username = ptr("")

	errs, ok := AsValidationErrors(e.Validate())
	if !ok {
		t.Fatal("expected ValidationErrors")
	}
	for _, field := range []string{"source_id", "lineage", "actor.username"} {
		if !errs.Field(field) {
			t.Errorf("expected %s to be reported alongside the others, got: %v", field, errs)
		}
	}
}

// Unknown attribution must survive as unknown. The empty string is how a
// missing value quietly becomes indistinguishable from an observed blank one.
func TestUnobservedActorStaysNull(t *testing.T) {
	e := base(0x3A2F110, "2026-08-19T14:32:07.412000Z")
	if e.Actor.Known() {
		t.Fatal("a fresh actor must report itself as unobserved")
	}

	encoded, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Actor.Username != nil {
		t.Errorf("unobserved username became %q across serialization", *decoded.Actor.Username)
	}
	if decoded.Actor.Known() {
		t.Error("unobserved attribution became known across serialization")
	}
}

// Present, SQL NULL, and not-captured are three different things.
func TestValueStatesRemainDistinct(t *testing.T) {
	e := scenarios()["null_and_unchanged_toast"][0]
	encoded, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Unmarshal(encoded)
	if err != nil {
		t.Fatal(err)
	}
	old := decoded.Changes[0].Old

	reviewer, present := old["reviewed_by"]
	if !present {
		t.Fatal("reviewed_by should be present and explicitly NULL")
	}
	if reviewer != nil {
		t.Errorf("SQL NULL became %q", *reviewer)
	}
	if _, present := old["body"]; present {
		t.Error("an uncaptured column must be absent, not empty")
	}
	if len(decoded.Changes[0].Warnings) == 0 {
		t.Error("an uncaptured column must be explained by a warning")
	}
}
