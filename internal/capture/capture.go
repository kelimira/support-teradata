// Package capture turns recorded PostgreSQL test_decoding output into evidence
// envelopes.
//
// IT IS A MEASUREMENT INSTRUMENT, NOT THE CONNECTOR.
//
// The production capture path is pgoutput and belongs to M3. This reads the
// textual test_decoding plugin because it buys a real measurement today at the
// cost of a tool we intend to delete — and the whole point of the measurement
// is that every number in the design so far comes from fixtures authored by the
// same person who wrote the discriminators they test.
//
// The distinction matters enough to state twice: the prototype shipped a
// connector that requested pgoutput and then fed its bytes to a test_decoding
// text parser, and nobody noticed for months. Nothing here may become that.
//
// The grammar below was measured against a live PostgreSQL rather than assumed:
//
//	BEGIN 830
//	table public.orders: INSERT: id[integer]:1 name[text]:'alice' note[text]:null
//	table public.orders: UPDATE: old-key: id[integer]:1 ... new-tuple: id[integer]:1 ...
//	table public.orders: DELETE: id[integer]:2
//	table public.orders: TRUNCATE: (no-flags)
//	COMMIT 830 (at 2026-08-20 12:23:36.111284+00)
//
// Two properties of that grammar broke the prototype's regex and are handled
// here: a value may contain a colon or a quote ('bob: with colon'), and BEGIN
// and COMMIT carry the transaction id, which the prototype discarded — which is
// why it had no transaction boundaries at all.
package capture

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/kelimira/quell/internal/evidence"
)

// commitTimeLayout is what test_decoding emits with include-timestamp on.
const commitTimeLayout = "2006-01-02 15:04:05.999999-07"

// Parse reads captured lines of the form "<lsn>\t<xid>\t<data>" and returns one
// envelope per committed transaction, in commit order.
//
// A transaction that never commits produces nothing, which is correct: rolled
// back work is not evidence.
func Parse(r io.Reader, sourceID, lineage string) ([]evidence.Envelope, error) {
	var out []evidence.Envelope

	var current *evidence.Envelope
	var beginLSN string

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	line := 0

	for sc.Scan() {
		line++
		raw := sc.Text()
		if strings.TrimSpace(raw) == "" {
			continue
		}
		parts := strings.SplitN(raw, "\t", 3)
		if len(parts) != 3 {
			return nil, fmt.Errorf("line %d: expected lsn, xid and data separated by tabs", line)
		}
		lsn, xid, data := parts[0], parts[1], parts[2]

		switch {
		case strings.HasPrefix(data, "BEGIN"):
			beginLSN = lsn
			current = &evidence.Envelope{
				SchemaVersion:  evidence.SchemaVersion,
				SourceID:       sourceID,
				SourceType:     evidence.SourcePostgreSQL,
				Lineage:        lineage,
				TransactionRef: xid,
			}

		case strings.HasPrefix(data, "COMMIT"):
			if current == nil {
				return nil, fmt.Errorf("line %d: COMMIT with no BEGIN", line)
			}
			ts, err := commitTime(data)
			if err != nil {
				return nil, fmt.Errorf("line %d: %w", line, err)
			}
			current.CommitTime = ts
			current.Begin = position(beginLSN)
			current.Commit = position(lsn)

			// A transaction with no row changes is a real thing on a busy
			// database and is not evidence of anything. Dropping it here keeps
			// the capture comparable with the authored corpus, whose builder
			// refuses an empty transaction outright.
			if len(current.Changes) > 0 {
				out = append(out, *current)
			}
			current = nil

		case strings.HasPrefix(data, "table "):
			if current == nil {
				return nil, fmt.Errorf("line %d: change outside a transaction", line)
			}
			c, err := parseChange(data)
			if err != nil {
				return nil, fmt.Errorf("line %d: %w", line, err)
			}
			c.Seq = len(current.Changes)
			current.Changes = append(current.Changes, c)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("read capture: %w", err)
	}
	return out, nil
}

// commitTime extracts the timestamp from "COMMIT 830 (at 2026-... +00)".
func commitTime(data string) (evidence.Timestamp, error) {
	open := strings.Index(data, "(at ")
	close := strings.LastIndex(data, ")")
	if open < 0 || close <= open {
		return evidence.Timestamp{}, fmt.Errorf(
			"COMMIT carries no timestamp; capture with include-timestamp on, since commit time governs ordering")
	}
	t, err := time.Parse(commitTimeLayout, data[open+4:close])
	if err != nil {
		return evidence.Timestamp{}, fmt.Errorf("commit timestamp %q: %w", data[open+4:close], err)
	}
	return evidence.NewTimestamp(t), nil
}

// position converts a PostgreSQL LSN string into an engine-neutral position.
func position(lsn string) evidence.Position {
	var ordinal uint64
	if hi, lo, ok := strings.Cut(lsn, "/"); ok {
		h, _ := strconv.ParseUint(hi, 16, 64)
		l, _ := strconv.ParseUint(lo, 16, 64)
		ordinal = h<<32 | l
	}
	return evidence.Position{Raw: lsn, Ordinal: ordinal}
}

// parseChange handles one "table schema.name: OP: ..." line.
func parseChange(data string) (evidence.Change, error) {
	rest := strings.TrimPrefix(data, "table ")
	relation, rest, ok := strings.Cut(rest, ": ")
	if !ok {
		return evidence.Change{}, fmt.Errorf("malformed change line")
	}
	schema, table, ok := strings.Cut(relation, ".")
	if !ok {
		schema, table = "public", relation
	}

	op, rest, ok := strings.Cut(rest, ":")
	if !ok {
		return evidence.Change{}, fmt.Errorf("change line has no operation")
	}
	c := evidence.Change{Schema: schema, Table: strings.TrimSpace(table)}

	switch strings.TrimSpace(op) {
	case "INSERT":
		c.Operation = evidence.OpInsert
		c.New = parseFields(rest)
		c.Key = keyOf(c.New)
	case "DELETE":
		c.Operation = evidence.OpDelete
		// Under the default replica identity this carries the primary key and
		// nothing else, which is measured rather than assumed.
		c.Key = parseFields(rest)
	case "UPDATE":
		c.Operation = evidence.OpUpdate
		if before, after, split := strings.Cut(rest, " new-tuple:"); split {
			c.Old = parseFields(strings.TrimPrefix(strings.TrimSpace(before), "old-key:"))
			c.New = parseFields(after)
		} else {
			c.New = parseFields(rest)
		}
		c.Key = keyOf(c.New)
	case "TRUNCATE":
		c.Operation = evidence.OpTruncate
	default:
		return evidence.Change{}, fmt.Errorf("unknown operation %q", strings.TrimSpace(op))
	}
	return c, nil
}

// keyOf picks the identifying column. test_decoding does not say which column
// is the key, so this takes "id" when present — true of the workload this
// instrument was built to read, and stated rather than silently assumed.
func keyOf(values map[string]*string) map[string]*string {
	if v, ok := values["id"]; ok {
		return map[string]*string{"id": v}
	}
	return nil
}
