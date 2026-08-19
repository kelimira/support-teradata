package evidence

import (
	"errors"
	"fmt"
	"strings"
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

func (errs ValidationErrors) Error() string {
	parts := make([]string, len(errs))
	for i, e := range errs {
		parts[i] = e.Error()
	}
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

	if e.SchemaVersion == "" {
		add("schema_version", "is required")
	}
	if e.SourceID == "" {
		add("source_id", "is required")
	}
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

func validateChange(i int, c Change, add func(field, reason string)) {
	at := func(f string) string { return fmt.Sprintf("changes[%d].%s", i, f) }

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

	switch c.Operation {
	case OpInsert:
		if c.Old != nil {
			add(at("old"), "must be absent for INSERT; there is no prior row")
		}
	case OpDelete:
		if c.New != nil {
			add(at("new"), "must be absent for DELETE; there is no resulting row")
		}
	case OpTruncate:
		// TRUNCATE is a table-level event. Row shapes on it would imply the
		// capture layer observed rows it cannot have observed.
		if c.Key != nil || c.Old != nil || c.New != nil {
			add(at("operation"), "TRUNCATE is table-level and must carry no key, old or new values")
		}
	}
}

// AsValidationErrors extracts the detail from an error returned by Validate.
func AsValidationErrors(err error) (ValidationErrors, bool) {
	var errs ValidationErrors
	ok := errors.As(err, &errs)
	return errs, ok
}
