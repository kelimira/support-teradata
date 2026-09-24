package evidence

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"
)

// ValidationError names the field that is wrong and why. Messages are written
// to be actionable on their own: a decoder author reading one in a log should
// not need to open this file.
type ValidationError struct {
	Field  string
	Reason string
}

func (e ValidationError) Error() string { return e.Field + ": " + e.Reason }

// ValidationErrors is every problem found, not just the first. A capture bug
// usually produces several at once, and reporting one at a time turns a single
// fix into several round trips.
type ValidationErrors []ValidationError

// Error renders every problem, in a stable order.
//
// Sorting is not cosmetic. Several checks iterate maps — the actor fields, and
// the key, old and new column maps — and Go randomises map iteration, so the
// same invalid envelope produced a different message on each run. That message
// is embedded verbatim in the replay artifact, which made the artifact
// non-deterministic exactly when something went wrong: the one case where a
// reproducible record matters most.
func (errs ValidationErrors) Error() string {
	parts := make([]string, len(errs))
	for i, e := range errs {
		parts[i] = e.Error()
	}
	sort.Strings(parts)
	return strings.Join(parts, "; ")
}

// Field reports whether any error concerns the named field. Tests assert on
// this rather than on message text, so wording stays free to improve.
func (errs ValidationErrors) Field(name string) bool {
	for _, e := range errs {
		if e.Field == name {
			return true
		}
	}
	return false
}

// Validate reports every way an envelope violates the contract.
func (e Envelope) Validate() error {
	var errs ValidationErrors
	add := func(field, reason string) {
		errs = append(errs, ValidationError{Field: field, Reason: reason})
	}

	switch e.SchemaVersion {
	case SchemaVersion:
	case "":
		add("schema_version", "is required")
	default:
		add("schema_version", fmt.Sprintf("%q is not a version this build understands (expected %q)", e.SchemaVersion, SchemaVersion))
	}
	if e.SourceID == "" {
		add("source_id", "is required")
	}
	// Identity is source_id + lineage + commit ordinal, joined by a separator.
	// A separator inside either field makes the join ambiguous, and two
	// different transactions can then produce the same logical id — which the
	// ledger reads as redelivery and drops. "host:port" is the obvious thing to
	// put in a source id, so this must fail loudly at configuration time.
	checkIdentityPart("source_id", e.SourceID, add)
	checkIdentityPart("lineage", e.Lineage, add)

	// The UTF-8 rule was applied to change contents but not to the two fields
	// identity is built from — the half that actually loses evidence. Invalid
	// bytes here are rewritten to U+FFFD on the wire, so two distinct sources
	// collapse into one identity on reload and the second transaction is
	// dropped as a duplicate.
	checkUTF8("source_id", e.SourceID, add)
	checkUTF8("lineage", e.Lineage, add)
	switch e.SourceType {
	case SourcePostgreSQL, SourceMySQL:
	case "":
		add("source_type", "is required")
	default:
		add("source_type", fmt.Sprintf("%q is not a known engine", e.SourceType))
	}

	// Identity depends on lineage. Without it, a position from before a
	// failover cannot be told apart from one issued after.
	if e.Lineage == "" {
		add("lineage", "is required because transaction identity is derived from it")
	}
	if e.CommitTime.IsZero() {
		add("commit_time", "is required; commit time governs ordering and windows")
	}
	// A position with no rendering cannot be handed back to the engine, which
	// is the whole reason Raw exists beside Ordinal.
	if e.Commit.Raw == "" {
		add("commit.raw", "is required; a position with no engine rendering cannot be resumed from")
	}
	// Since uses an exclusive lower bound and the zero Position means "from the
	// beginning", so a transaction at ordinal 0 would be accepted, acknowledged,
	// and yet unreachable — the ledger would report a position whose evidence
	// cannot be read back. PostgreSQL never issues LSN 0/0; rejecting it here
	// keeps the hole closed for engines that derive their own ordinals.
	if e.Commit.Ordinal == 0 {
		add("commit.ordinal", "must not be zero; the zero position means 'from the beginning', so evidence there cannot be retrieved")
	}
	if e.Commit.Ordinal < e.Begin.Ordinal {
		add("commit", fmt.Sprintf("ordinal %d precedes begin ordinal %d", e.Commit.Ordinal, e.Begin.Ordinal))
	}

	validateActor(e.Actor, add)

	for i, c := range e.Changes {
		// Sequence numbers are identity, not decoration: ChangeID is built
		// from them, so a gap or a repeat makes two changes indistinguishable.
		if c.Seq != i {
			add(fmt.Sprintf("changes[%d].seq", i), fmt.Sprintf("is %d; sequence must be contiguous from 0", c.Seq))
		}
		validateChange(i, c, add)
	}
	if e.CountsOnly != nil {
		validateCountsOnly(e, add)
	}

	if len(errs) == 0 {
		return nil
	}
	return errs
}

// validateActor enforces the rule that unknown stays unknown. An empty string
// is how a missing value quietly becomes indistinguishable from an observed
// blank one, and attribution we cannot defend is worse than none.
func validateActor(a Actor, add func(field, reason string)) {
	for field, v := range map[string]*string{
		"actor.username":    a.Username,
		"actor.client_addr": a.ClientAddr,
		"actor.application": a.Application,
	} {
		if v != nil && *v == "" {
			add(field, "is an empty string; unobserved attribution must be null")
		}
	}
}

// checkIdentityPart rejects the characters used to join a logical id.
func checkIdentityPart(field, value string, add func(field, reason string)) {
	for _, sep := range []string{IDSeparator, ChangeSeparator} {
		if strings.Contains(value, sep) {
			add(field, fmt.Sprintf("must not contain %q; it separates the parts of a logical id, and an ambiguous id is silently dropped as a duplicate", sep))
		}
	}
}

// checkUTF8 rejects text the wire format cannot carry faithfully.
//
// encoding/json substitutes U+FFFD for invalid UTF-8 and returns no error, so a
// latin1 or SQL_ASCII database, or any raw byte column, would be recorded under
// a table name or with a value that is not what the database held. Silent
// corruption is worse than a refusal: capture must decide how to render bytes
// it cannot represent as text, and say so with a warning.
func checkUTF8(field, value string, add func(field, reason string)) {
	if !utf8.ValidString(value) {
		add(field, "is not valid UTF-8; capture must render unrepresentable bytes explicitly and attach a warning rather than let them be silently replaced")
	}
}

func validateChange(i int, c Change, add func(field, reason string)) {
	at := func(f string) string { return fmt.Sprintf("changes[%d].%s", i, f) }

	// Each field name is formatted only for a value that fails: Accept
	// validates every change of every transaction, and formatting the name
	// of every column of every row that passes was most of what validation
	// cost on a large one.
	if !utf8.ValidString(c.Schema) {
		checkUTF8(at("schema"), c.Schema, add)
	}
	if !utf8.ValidString(c.Table) {
		checkUTF8(at("table"), c.Table, add)
	}
	for _, m := range []struct {
		name   string
		values map[string]*string
	}{{"key", c.Key}, {"old", c.Old}, {"new", c.New}} {
		for col, v := range m.values {
			if !utf8.ValidString(col) {
				checkUTF8(at(m.name+"."+col+" (column name)"), col, add)
			}
			if v != nil && !utf8.ValidString(*v) {
				checkUTF8(at(m.name+"."+col), *v, add)
			}
		}
	}

	switch c.Operation {
	case OpInsert, OpUpdate, OpDelete, OpTruncate:
	case "":
		add(at("operation"), "is required")
	default:
		add(at("operation"), fmt.Sprintf("%q is not a known operation", c.Operation))
	}

	if c.Table == "" {
		add(at("table"), "is required")
	}
	if c.Schema == "" {
		add(at("schema"), "is required")
	}

	// Emptiness is tested with len rather than nil throughout, because the wire
	// format drops empty maps. Testing nil would make a change valid before
	// serialization and invalid after it, or the reverse — and for a system
	// whose fitness function is byte-identical replay, a validity verdict that
	// flips across the wire means capture and replay are checking different
	// things.
	switch c.Operation {
	case OpInsert:
		if len(c.Old) > 0 {
			add(at("old"), "must be absent for INSERT; there is no prior row")
		}
		if len(c.New) == 0 {
			add(at("new"), "is required for INSERT; a row was added and nothing records what it held")
		}
	case OpUpdate:
		if len(c.Key) == 0 {
			add(at("key"), "is required for UPDATE; without replica identity the changed row cannot be named")
		}
		if len(c.New) == 0 {
			add(at("new"), "is required for UPDATE; the resulting row is what changed")
		}
	case OpDelete:
		if len(c.New) > 0 {
			add(at("new"), "must be absent for DELETE; there is no resulting row")
		}
		if len(c.Key) == 0 {
			add(at("key"), "is required for DELETE; a deletion that cannot name its row is not evidence")
		}
	case OpTruncate:
		// TRUNCATE is a table-level event. Row shapes on it would imply the
		// capture layer observed rows it cannot have observed.
		if len(c.Key) > 0 || len(c.Old) > 0 || len(c.New) > 0 {
			add(at("operation"), "TRUNCATE is table-level and must carry no key, old or new values")
		}
	}
}

// validateCountsOnly holds a counts-only transaction to the same standard as
// one carried change by change: every count names its relation, and the counts
// add up to what the record says it saw.
func validateCountsOnly(e Envelope, add func(field, reason string)) {
	s := e.CountsOnly
	if len(e.Changes) > 0 {
		// Both at once would count every held change twice.
		add("changes", "must be empty when counts_only is set; the counts already include every change")
	}
	if s.Reason == "" {
		add("counts_only.reason", "is required; a transaction recorded without its changes must say why")
	}
	if s.BudgetBytes <= 0 {
		add("counts_only.budget_bytes", "must be positive; a transaction is counted only when it crossed a budget")
	}
	if len(s.Relations) == 0 {
		add("counts_only.relations", "is required; a transaction too large to hold changed at least one relation")
	}
	total := 0
	for i, r := range s.Relations {
		at := func(f string) string { return fmt.Sprintf("counts_only.relations[%d].%s", i, f) }
		if r.Schema == "" {
			add(at("schema"), "is required")
		}
		if r.Table == "" {
			add(at("table"), "is required")
		}
		checkUTF8(at("schema"), r.Schema, add)
		checkUTF8(at("table"), r.Table, add)
		if r.Inserted < 0 || r.Updated < 0 || r.Deleted < 0 || r.Truncated < 0 || r.ValueBytes < 0 {
			add(at("counts"), "must not be negative")
		}
		total += r.Inserted + r.Updated + r.Deleted + r.Truncated
	}
	if total != s.Changes {
		add("counts_only.changes", fmt.Sprintf("is %d but the relations count %d; a total that disagrees with its parts is not a count", s.Changes, total))
	}
}

// AsValidationErrors extracts the detail from an error returned by Validate.
func AsValidationErrors(err error) (ValidationErrors, bool) {
	var errs ValidationErrors
	ok := errors.As(err, &errs)
	return errs, ok
}
