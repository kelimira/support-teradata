package evidence

import (
	"fmt"
	"strings"
	"time"
)

// TimestampLayout is the one rendering of a commit time this system emits.
//
// time.RFC3339Nano cannot be used: it trims trailing zeros, so the same instant
// serializes differently depending on its value. Byte-stable replay is the
// fitness function for the whole pipeline, so the layout is fixed-width with
// exactly microsecond precision — the resolution PostgreSQL commit timestamps
// actually carry.
const TimestampLayout = "2006-01-02T15:04:05.000000Z"

// Timestamp is a commit time that serializes identically every time.
//
// It is always UTC. A source's local zone is not evidence, and normalizing at
// the boundary means nothing downstream has to remember to.
type Timestamp time.Time

// NewTimestamp normalizes t to UTC at microsecond resolution.
func NewTimestamp(t time.Time) Timestamp {
	return Timestamp(t.UTC().Truncate(time.Microsecond))
}

func (ts Timestamp) Time() time.Time { return time.Time(ts) }

func (ts Timestamp) IsZero() bool { return time.Time(ts).IsZero() }

// String renders the canonical form. Normalisation happens here as well as in
// NewTimestamp because Timestamp is a defined type over time.Time, so
// Timestamp(t) is a legal conversion that bypasses the constructor entirely.
// Normalising only in the constructor would mean a value built that way carries
// sub-microsecond precision that the wire silently drops — bytes stay stable,
// so no round-trip test would ever see it, but two envelopes that replay to
// different values would compare equal on the wire.
func (ts Timestamp) String() string {
	return time.Time(ts).UTC().Truncate(time.Microsecond).Format(TimestampLayout)
}

func (ts Timestamp) MarshalJSON() ([]byte, error) {
	return []byte(`"` + ts.String() + `"`), nil
}

func (ts *Timestamp) UnmarshalJSON(b []byte) error {
	raw := string(b)

	// A null commit time is not a zero commit time. Accepting it would produce
	// an envelope that marshals back as year 1 rather than as null, so the
	// bytes would not round trip — and commit time is the ordering authority,
	// so an envelope without one is not evidence.
	if raw == "null" {
		return fmt.Errorf("commit_time is null; commit time governs ordering and is required")
	}
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return fmt.Errorf("commit_time must be a quoted string in %s, got %s", TimestampLayout, raw)
	}

	s := strings.Trim(raw, `"`)
	t, err := time.Parse(TimestampLayout, s)
	if err != nil {
		return fmt.Errorf("commit_time %q is not %s: %w", s, TimestampLayout, err)
	}
	*ts = Timestamp(t.UTC())
	return nil
}

// NewTimestampFromLayout parses a timestamp in the canonical layout. It exists
// so that callers building envelopes from recorded text do not each reimplement
// the layout and drift from it.
func NewTimestampFromLayout(s string) (Timestamp, error) {
	t, err := time.Parse(TimestampLayout, s)
	if err != nil {
		return Timestamp{}, fmt.Errorf("%q is not %s: %w", s, TimestampLayout, err)
	}
	return NewTimestamp(t), nil
}
