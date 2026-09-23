package retention

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// slotQuery reads everything needed to judge one slot, in a single round trip.
//
// pg_current_wal_lsn() - restart_lsn rather than safe_wal_size: see the comment
// on Observation.HeldBytes for the measurement that decided it.
//
// Every column is read as text and parsed here. That costs a little work and
// removes an entire class of problem: pg_lsn's binary representation and the
// numeric type returned by LSN subtraction both have wire formats this code
// would otherwise have to know, and getting one wrong yields a plausible number
// rather than an error.
// max_slot_wal_keep_size comes back with the slot rather than from a separate
// call so the two cannot describe different moments -- and because without it
// this package cannot tell a healthy slot from one nothing is watching. See
// Unguarded.
const slotQuery = `
SELECT active,
       restart_lsn::text,
       confirmed_flush_lsn::text,
       wal_status,
       (pg_current_wal_lsn() - restart_lsn)::text,
       (SELECT setting::bigint >= 0 FROM pg_settings WHERE name = 'max_slot_wal_keep_size')
FROM pg_replication_slots
WHERE slot_name = $1`

// Monitor reads slot retention from a PostgreSQL server.
//
// It holds its OWN connection, separate from the replication stream. That is not
// an inefficiency to fix later: a connection in CopyBoth mode is streaming and
// cannot answer questions, and the moment retention most needs observing is
// exactly when the streaming connection is wedged or gone.
//
// Primary only. pg_current_wal_lsn() raises an error during recovery, so a
// Monitor pointed at a standby fails loudly rather than reporting a wrong
// number. Logical decoding on standbys arrived in PostgreSQL 16 and is not
// something this supports yet.
type Monitor struct {
	pg *pgconn.PgConn

	// rows runs slotQuery and returns its result rows, as a seam so parsing is
	// testable without a database. A nil cell is a SQL NULL.
	rows func(ctx context.Context, slot string) ([][][]byte, error)
}

// Connect opens a monitoring connection.
func Connect(ctx context.Context, connString string) (*Monitor, error) {
	cfg, err := pgconn.ParseConfig(connString)
	if err != nil {
		return nil, fmt.Errorf("connect for retention monitoring: %w", err)
	}
	return ConnectConfig(ctx, cfg)
}

// ConnectConfig opens a monitoring connection from a prepared configuration,
// for callers whose credentials and TLS roots cannot be expressed as a string.
// cfg must come from pgconn.ParseConfig, which pgconn requires.
func ConnectConfig(ctx context.Context, cfg *pgconn.Config) (*Monitor, error) {
	pg, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect for retention monitoring: %w", err)
	}
	return Adopt(pg), nil
}

// Adopt builds a Monitor over a connection the caller opened and shares. The
// agent keeps one ordinary connection beside its stream and asks it for the
// slot and for table sizes in turn; two connections for two queries a minute
// apart would be a second footprint on the customer's connection limit for
// nothing. Close closes the adopted connection.
func Adopt(pg *pgconn.PgConn) *Monitor {
	m := &Monitor{pg: pg}
	m.rows = func(ctx context.Context, slot string) ([][][]byte, error) {
		res := pg.ExecParams(ctx, slotQuery, [][]byte{[]byte(slot)}, nil, nil, nil).Read()
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Rows, nil
	}
	return m
}

// Close releases the monitoring connection.
func (m *Monitor) Close(ctx context.Context) error {
	if m == nil || m.pg == nil {
		return nil
	}
	return m.pg.Close(ctx)
}

// Observe reads one slot.
//
// The receiver must be non-nil and constructed by Connect. Unlike Close, this
// does not tolerate a zero-value Monitor: a Monitor that cannot query has
// nothing safe to report, and returning a zero Observation would grade as
// Missing, which is a finding about the SERVER rather than about the caller.
//
// A slot that is absent is reported as Exists=false rather than as an error: a
// vanished slot is a finding, not a failure to look. It is the caller's job to
// treat it as serious, and Assess does.
func (m *Monitor) Observe(ctx context.Context, slot string) (Observation, error) {
	if m == nil || m.rows == nil {
		return Observation{Slot: slot}, fmt.Errorf(
			"retention monitor for %q is not connected; use Connect", slot)
	}

	rows, err := m.rows(ctx, slot)
	if err != nil {
		return Observation{Slot: slot}, fmt.Errorf("reading slot %q: %w", slot, err)
	}

	switch len(rows) {
	case 0:
		return Observation{Slot: slot, Exists: false}, nil
	case 1:
	default:
		// slot_name is the primary key of pg_replication_slots, so this cannot
		// happen -- and if it ever does, guessing which row is right is worse
		// than saying so.
		return Observation{Slot: slot}, fmt.Errorf(
			"pg_replication_slots returned %d rows for slot %q, which is supposed to be unique",
			len(rows), slot)
	}

	row := rows[0]
	if len(row) != 6 {
		return Observation{Slot: slot}, fmt.Errorf(
			"expected 6 columns for slot %q, got %d; the query and this parser disagree",
			slot, len(row))
	}

	o := Observation{Slot: slot, Exists: true}
	// nil is SQL NULL; a zero-length slice is an empty value. `len(x) > 0`
	// cannot tell them apart, and this file spends several comments on the
	// distinction elsewhere while two columns quietly threw it away.
	//
	// It matters most for row[5]. A NULL there means the server would not say
	// whether max_slot_wal_keep_size is set, and reading that as "not capped"
	// makes the connector print an unconditional claim it has no basis for --
	// "no cap set (max_slot_wal_keep_size = -1), so the server will never raise
	// unreserved or lost by itself". Unknown is not the same as uncapped, and
	// the difference decides whether anything can raise an alarm for this slot
	// at all.
	isTrue := func(cell []byte) bool { return cell != nil && len(cell) > 0 && cell[0] == 't' }

	o.Active = isTrue(row[0])
	// Empty when the server returned NULL, which is reachable and is handled as
	// its own case in Assess rather than falling through to healthy.
	o.Status = string(row[3])
	o.ServerCapped = isTrue(row[5])
	o.ServerCapUnknown = row[5] == nil

	// row[4] can be NULL for the same reason row[1] can: a slot reserving no
	// write-ahead log has no restart position to subtract from, so the
	// subtraction is NULL too. Zero is right; arriving there by parsing "" is
	// not.

	// restart_lsn is NULL in two states, and only the first was documented here:
	// a slot the server has not yet assigned a position, AND every invalidated
	// (lost) slot. Nothing is retained in the first; in the second the log is
	// already gone, so zero is right for a different reason and Assess grades it
	// from wal_status rather than from the byte count.
	//
	// Either way it must come from an explicit NULL check, not from parsing "".
	if row[1] != nil {
		if o.RestartLSN, err = parseLSN(string(row[1])); err != nil {
			return Observation{Slot: slot}, fmt.Errorf("restart_lsn for %q: %w", slot, err)
		}
	}
	if row[2] != nil {
		if o.ConfirmedFlushLSN, err = parseLSN(string(row[2])); err != nil {
			return Observation{Slot: slot}, fmt.Errorf("confirmed_flush_lsn for %q: %w", slot, err)
		}
	}
	if row[4] != nil {
		held, err := strconv.ParseUint(strings.TrimSpace(string(row[4])), 10, 64)
		if err != nil {
			return Observation{Slot: slot}, fmt.Errorf(
				"retained bytes for %q: %q is not a count: %w", slot, row[4], err)
		}
		o.HeldBytes = held
	}

	return o, nil
}

// parseLSN reads PostgreSQL's pg_lsn text form: two 32-bit halves in hex,
// separated by a slash.
func parseLSN(s string) (uint64, error) {
	s = strings.TrimSpace(s)
	slash := strings.IndexByte(s, '/')
	if slash < 0 {
		return 0, fmt.Errorf("%q is not a position: expected two halves separated by /", s)
	}
	high, err := strconv.ParseUint(s[:slash], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("%q: high half: %w", s, err)
	}
	low, err := strconv.ParseUint(s[slash+1:], 16, 32)
	if err != nil {
		return 0, fmt.Errorf("%q: low half: %w", s, err)
	}
	return high<<32 | low, nil
}
