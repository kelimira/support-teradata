// Package retention observes how much write-ahead log a replication slot is
// holding on the server, and judges whether that is safe.
//
// It exists because of one sentence in the testing design: a tool that can fill
// a customer's pg_wal volume takes down their primary and never gets installed
// twice. A logical replication slot holds WAL until the client acknowledges it,
// so an engine that stops consuming -- crashed, wedged, or merely slow -- is
// indistinguishable from an engine that is deliberately retaining, and the
// database pays for both.
//
// This package decides NOTHING about what to do when retention is unsafe. It
// reports. The action is a product decision with a real cost either way, and
// deferring it costs nothing: the observation is what makes the decision
// informed, and it is useful on its own.
//
// ONE ACTION IS PROHIBITED, and it is written here because it is the tempting
// one: never advance the slot to relieve pressure. It works, it is a single
// call, it makes every graph healthy, and it silently destroys exactly the
// evidence this product exists to preserve. It is acknowledging on receipt,
// chosen deliberately.
package retention

import "fmt"

// Level is how bad the situation is, worst-wins.
type Level int

const (
	// Healthy: the slot is holding less than the configured budget and the
	// server is not concerned.
	Healthy Level = iota

	// Unguarded: nothing can ever raise an alarm for this slot. No local budget
	// is set AND the server has max_slot_wal_keep_size = -1, which is the
	// default, so PostgreSQL will never report unreserved or lost no matter how
	// much it retains.
	//
	// This level exists because the package shipped without it and was therefore
	// vacuous in exactly the way its founding measurement condemned. Review
	// measured a real slot holding 1.5 GB grading HEALTHY, forever, at any
	// volume. The doc comment justified a zero budget as "an operator who has set
	// max_slot_wal_keep_size" -- and the code never checked that precondition.
	// A check that cannot fail is not a check.
	Unguarded

	// OverBudget: our own limit is exceeded. The SERVER is still fine -- this is
	// a policy signal about disk usage, not an alarm about data.
	OverBudget

	// AtRisk: the server reports the slot has outrun max_slot_wal_keep_size and
	// the WAL it needs is no longer guaranteed. Loss has not happened yet.
	AtRisk

	// Lost: the server reports the required WAL is already gone. This slot can
	// no longer resume; whatever it had not consumed is unrecoverable.
	Lost

	// Missing: there is no such slot. NOT healthy -- a slot that has vanished is
	// a stream that cannot resume, and every subsequent transaction goes
	// unobserved. Zero bytes retained is the same reading a healthy idle slot
	// gives, which is why absence needs its own level rather than a byte count.
	Missing
)

func (l Level) String() string {
	switch l {
	case Healthy:
		return "healthy"
	case Unguarded:
		return "unguarded"
	case OverBudget:
		return "over_budget"
	case AtRisk:
		return "at_risk"
	case Lost:
		return "lost"
	case Missing:
		return "missing"
	}
	return fmt.Sprintf("Level(%d)", int(l))
}

// Observation is what the server said about one slot at one moment.
type Observation struct {
	Slot string

	// Exists is false when the slot is not in pg_replication_slots at all. Every
	// other field is meaningless when it is false.
	Exists bool

	// Active reports whether ANY process currently holds the slot -- not
	// specifically a walsender, which is what this comment used to claim.
	// Measured: a plain psql backend holding a temporary slot reports active=t
	// with zero walsenders in pg_stat_activity.
	//
	// Either way an inactive slot still holds WAL -- that is the whole hazard --
	// so this is diagnostic, not a safety signal.
	Active bool

	// HeldBytes is pg_current_wal_lsn() - restart_lsn: what the server must keep
	// because of this slot.
	//
	// Deliberately NOT safe_wal_size, which is the field one would reach for
	// first. safe_wal_size is NULL whenever max_slot_wal_keep_size is -1, and -1
	// is the DEFAULT -- so a check built on it is vacuous on a stock PostgreSQL
	// and would report healthy while the volume filled. Measured: a slot holding
	// 41 MB reported safe_wal_size NULL; setting a cap, with nothing else
	// changed, made the same slot report 477 MB of headroom.
	HeldBytes uint64

	// Status is the server's own wal_status: reserved, extended, unreserved or
	// lost -- or EMPTY, when the server returned NULL.
	//
	// NULL is reachable and was documented here as impossible. A physical slot
	// created without reserving WAL reports NULL for wal_status, restart_lsn and
	// the retained byte count all at once; measured on PostgreSQL 15. It means
	// the slot reserves nothing, so zero really is the right answer -- but it has
	// to be recognised rather than arrived at by accident, because "the server
	// declined to state a status" and "the server says fine" are different
	// things that must not share a code path.
	Status string

	// ServerCapped reports whether max_slot_wal_keep_size is set on the server.
	// When it is not -- the default -- PostgreSQL never raises unreserved or
	// lost, so its verdict cannot be relied on as the only ceiling. See Unguarded.
	ServerCapped bool

	// ServerCapUnknown says the server would not tell us. It is the third state
	// that a bool cannot hold, and it is not the same as "not capped": one is a
	// fact about the server, the other is a fact about our reading of it.
	//
	// It changes nothing about the grade -- an unknown cap is treated as no cap,
	// which is the conservative direction, because assuming a ceiling that may
	// not exist is how a slot goes unwatched. What it changes is what we SAY.
	ServerCapUnknown bool

	// RestartLSN is the position the server must retain from. It is NOT
	// confirmed_flush_lsn, and the two differ: retention is measured from
	// restart_lsn, so computing held bytes from the confirmed position
	// understates what the database is actually carrying.
	RestartLSN        uint64
	ConfirmedFlushLSN uint64
}

// Assessment is an observation plus the judgement made of it.
type Assessment struct {
	Observation
	Level Level

	// Because states, in one line, what drove the level. A number without its
	// reason gets argued with; a reason gets acted on.
	Because string
}

// Assess judges an observation against a byte budget.
//
// limitBytes of zero means no local budget, in which case only the server's own
// verdict can raise the level. That is a real configuration -- an operator who
// has set max_slot_wal_keep_size is entitled to let the server be the authority.
func Assess(o Observation, limitBytes uint64) Assessment {
	at := func(l Level, format string, args ...any) Assessment {
		return Assessment{Observation: o, Level: l, Because: fmt.Sprintf(format, args...)}
	}

	if !o.Exists {
		return at(Missing,
			"replication slot %q does not exist; the stream cannot resume and every "+
				"transaction since it vanished is unobserved", o.Slot)
	}

	// The server's verdict outranks ours: it is talking about data, we are
	// talking about disk. This runs FIRST so no later branch can downgrade a
	// data-loss alarm into a disk signal.
	switch o.Status {
	case "lost":
		return at(Lost,
			"the server reports wal_status=lost for %q; the write-ahead log this slot "+
				"needs has already been removed and cannot be recovered", o.Slot)
	case "unreserved":
		// %s is the TOTAL retained, not the excess over the cap. Said plainly,
		// because an operator back-computing the cap from it would get it wrong.
		return at(AtRisk,
			"the server reports wal_status=unreserved for %q; it is holding %s in total and "+
				"has outrun max_slot_wal_keep_size, so the log it needs may be removed at "+
				"any moment", o.Slot, humanBytes(o.HeldBytes))
	case "":
		// NULL wal_status means the slot reserves no write-ahead log at all --
		// reachable, and once documented here as impossible. It is genuinely safe,
		// but ONLY when the byte count agrees. A server that declines to state a
		// status while the slot is demonstrably holding data is contradicting
		// itself, and a contradiction must never be graded healthy: that is how a
		// column this code failed to read becomes an all-clear.
		if o.HeldBytes == 0 && o.RestartLSN == 0 {
			return at(Healthy,
				"the server reports no write-ahead log reservation for %q (wal_status is null), "+
					"so it is retaining nothing", o.Slot)
		}
		return at(AtRisk,
			"the server reports no write-ahead log reservation for %q (wal_status is null) yet "+
				"the slot is holding %s from position %X/%X; these cannot both be true, and an "+
				"unreadable status is not an all-clear",
			o.Slot, humanBytes(o.HeldBytes), uint32(o.RestartLSN>>32), uint32(o.RestartLSN))
	}

	if limitBytes > 0 {
		if o.HeldBytes >= limitBytes {
			return at(OverBudget,
				"slot %q is holding %s, at or beyond the configured budget of %s; the server "+
					"is not yet at risk, but this is disk the database cannot reclaim",
				o.Slot, humanBytes(o.HeldBytes), humanBytes(limitBytes))
		}
		return at(Healthy, "slot %q is holding %s (wal_status=%s)",
			o.Slot, humanBytes(o.HeldBytes), o.Status)
	}

	// No local budget. That is only defensible when the SERVER has a ceiling --
	// otherwise nothing in this system can ever raise an alarm for this slot.
	if !o.ServerCapped {
		// "never ... at any volume" is a claim about the max_slot_wal_keep_size
		// mechanism specifically, and it is true of that one. PostgreSQL can
		// still invalidate a slot for other reasons -- insufficient wal_level,
		// a recovery conflict on a standby, and from 17 an idle slot timeout --
		// so the sentence names the mechanism rather than promising silence.
		how := "max_slot_wal_keep_size is unset on the server"
		if o.ServerCapUnknown {
			how = "the server would not report whether max_slot_wal_keep_size is set, " +
				"which is treated as unset because assuming a ceiling that may not exist " +
				"is how a slot goes unwatched"
		}
		return at(Unguarded,
			"slot %q is holding %s and NOTHING here can raise an alarm for it on volume: no "+
				"budget is configured, and %s, so PostgreSQL will not report unreserved or "+
				"lost however large this grows. Set a budget or set max_slot_wal_keep_size",
			o.Slot, humanBytes(o.HeldBytes), how)
	}

	return at(Healthy,
		"slot %q is holding %s (wal_status=%s); the server has max_slot_wal_keep_size set "+
			"and is not concerned", o.Slot, humanBytes(o.HeldBytes), o.Status)
}

// humanBytes reproduces PostgreSQL's pg_size_pretty, so a figure quoted in an
// alert can be compared directly against one read out of psql.
//
// The first version claimed that and did not do it -- it used a 1024 threshold
// and one decimal place, agreeing with the real function on 4 of 28 values. A
// test named TestHumanBytesMatchesPgSizePretty asserted a hand-written table of
// what the author believed pg_size_pretty returned, never called it, and got two
// of its own six rows wrong. An alert reading "1.0 GB" beside psql's "1024 MB"
// is exactly the confusion the claim promised to prevent.
//
// The real algorithm, from src/backend/utils/adt/dbsize.c: stay in bytes below
// 10*1024, then shift by 9 to keep one extra bit and round half-up on the way
// down. It switches units at 10240, not 1024, and prints integers.
//
// AND THEN THE CORRECTED VERSION WAS STILL WRONG, in the same way and for the
// same reason. PostgreSQL's second threshold is `limit * 2 - 1`; this had
// `limit * 2`. One off, at every unit boundary, and the effect is not a rounding
// difference -- it is a string pg_size_pretty cannot produce. Measured against
// PostgreSQL 15.19:
//
//	bytes       pg_size_pretty   this function (before)
//	10485247    10239 kB         10239 kB
//	10485248    10 MB            10240 kB     <-- 512 values per boundary
//	10485759    10 MB            10240 kB
//	10485760    10 MB            10 MB
//
// The tests could not see it, and that is the more useful half of the story.
// The in-package table and the live comparison list share the same ten values
// and NONE of them is within 512 bytes of a boundary, so the one comparison
// that uses the real server as its oracle was asking about the interior of each
// range. Both lists now carry the boundary values, from below and from above.
// HumanBytes renders a byte count the way an operator reads one. Exported
// because the number is for a person: a connector reporting what its slot costs
// the database should not have to reimplement the formatting the assessment
// already uses, or the same figure appears two ways in one product.
func HumanBytes(n uint64) string { return humanBytes(n) }

func humanBytes(n uint64) string {
	const limit = 10 * 1024
	// -1, exactly as dbsize.c has it. Without it the last 512 byte-values of
	// every range render one unit too small: "10240 kB" instead of "10 MB".
	const limit2 = limit*2 - 1

	if n < limit {
		return fmt.Sprintf("%d bytes", n)
	}

	// Half-kB units, so the +1)/2 below rounds rather than truncates.
	n >>= 9
	for _, unit := range []string{"kB", "MB", "GB", "TB"} {
		if n < limit2 || unit == "TB" {
			return fmt.Sprintf("%d %s", (n+1)/2, unit)
		}
		n >>= 10
	}
	return fmt.Sprintf("%d TB", (n+1)/2) // unreachable; the loop returns at TB
}
