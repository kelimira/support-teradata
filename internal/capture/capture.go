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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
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

	// A second pass, because an INSERT can precede the first DELETE that reveals
	// what the relation's key is. The whole stream is buffered anyway.
	learnKeys(out)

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
		// Key deliberately left unset here. An INSERT line carries every column,
		// so the key cannot be identified from the line alone -- see learnKeys.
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
		// Same as INSERT: filled in by learnKeys, or left absent.
	case "TRUNCATE":
		c.Operation = evidence.OpTruncate
	default:
		return evidence.Change{}, fmt.Errorf("unknown operation %q", strings.TrimSpace(op))
	}
	return c, nil
}

// learnKeys fills in the key of every INSERT and UPDATE, using the key columns
// that the relation's own DELETE lines revealed.
//
// This replaces a guess. The previous version took the column named "id" when
// present, which was true of the workload the instrument was built to read and
// false of most others -- `sessions(session_id)`, any composite key, and worse,
// any table with a NON-key column called "id", which was reported as a confident
// wrong key.
//
// The inference is exact rather than a better guess. Under replica identity
// DEFAULT -- the default -- a DELETE carries the primary key AND NOTHING ELSE,
// so the set of columns on a DELETE line IS the key. An UPDATE that changed its
// key carries the same set under `old-key:`. Both are read here.
//
// Where a relation was never deleted from and never had its key updated, the key
// columns are genuinely not observable from a test_decoding stream.
//
// For an INSERT the key is then left ABSENT, which is the three-state contract
// doing its job: absent means "not captured", which is what this is, and the
// comparison stage already refuses to score a feature whose inputs were not
// observed.
//
// FOR AN UPDATE, ABSENT IS NOT AN AVAILABLE ANSWER. The envelope contract
// requires a key on every update -- "without replica identity the changed row
// cannot be named" -- so an update with no key is REJECTED rather than recorded
// incomplete. Leaving it absent therefore does not withhold a feature, it
// discards the transaction.
//
// That is a regression this fix introduced and this fallback repairs. Measured on
// the capture path's own workload: qw.invoices receives 120 updates and zero
// deletes, so nothing reveals its key, and every one of those transactions was
// refused -- 120 of 492, aborting scripts/workload.sh, which is the documented
// route in design/testing.md 8.2.1. Before this inference existed the name-based
// guess found `id` on those lines and the same capture produced zero rejections.
//
// So the guess survives, as a LAST RESORT and only where nothing observable
// exists. The hazard it carries -- a non-key column called `id` read as the key
// -- is unchanged in kind and much smaller in surface: it can now only reach a
// relation that is never deleted from, where previously it applied to every
// relation whether or not its key was observable.
// lastResortKeyColumn is the name guessed for an UPDATE on a relation whose key
// nothing in the stream reveals. It is a guess, it is wrong on any table whose
// primary key is named otherwise, and it exists only because the alternative is
// discarding the transaction entirely.
const lastResortKeyColumn = "id"

func learnKeys(envelopes []evidence.Envelope) {
	// relation -> the column names that its deletes revealed as the key.
	keyCols := map[string][]string{}
	for _, e := range envelopes {
		for _, c := range e.Changes {
			var from map[string]*string
			switch {
			case c.Operation == evidence.OpDelete && len(c.Key) > 0:
				from = c.Key
			case c.Operation == evidence.OpUpdate && len(c.Old) > 0:
				from = c.Old
			default:
				continue
			}
			rel := c.Schema + "." + c.Table
			if _, known := keyCols[rel]; known {
				continue
			}
			cols := make([]string, 0, len(from))
			for name := range from {
				cols = append(cols, name)
			}
			sort.Strings(cols)
			keyCols[rel] = cols
		}
	}

	for i := range envelopes {
		for j := range envelopes[i].Changes {
			c := &envelopes[i].Changes[j]
			if len(c.Key) > 0 || len(c.New) == 0 {
				continue
			}
			cols, known := keyCols[c.Schema+"."+c.Table]
			if !known {
				// Nothing observable. An insert can carry an absent key; an
				// update cannot, so fall back rather than discard it.
				if c.Operation == evidence.OpUpdate {
					if v, ok := c.New[lastResortKeyColumn]; ok {
						c.Key = map[string]*string{lastResortKeyColumn: v}
					}
				}
				continue
			}
			key := make(map[string]*string, len(cols))
			for _, name := range cols {
				v, present := c.New[name]
				if !present {
					// The relation's shape changed mid-stream. Reporting a
					// partial key would compare two different things.
					key = nil
					break
				}
				key[name] = v
			}
			if key != nil {
				c.Key = key
			}
		}
	}
}
