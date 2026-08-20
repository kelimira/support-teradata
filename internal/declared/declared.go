// Package declared matches observed activity against jobs a customer told us
// about.
//
// It exists because of a measurement: a benign unbatched purge and a mass
// deletion differ only on history, so on a new source's first day they are
// indistinguishable. Waiting three nights to learn a cadence is the obvious fix
// and the wrong one — a customer's first week is exactly when they are least
// tolerant of noise. A database team already knows what their nightly jobs are,
// and asking turns three nights of waiting into a conversation at onboarding.
//
// The rule that shapes everything here: **a declaration is evidence, never a
// suppression.** An attacker who learns the declaration would otherwise shape
// the attack to match it, which is the evasion scenario with the customer's own
// help. So a match reports per dimension and never returns a single boolean,
// and deciding what a match does to severity is somebody else's job.
package declared

import (
	"fmt"
	"sort"
	"strings"

	"github.com/kelimira/quell/internal/features"
)

// Job is what a customer says one of their maintenance jobs looks like.
//
// Every field is optional. A team that knows only which tables a job touches
// should be able to say that much and get credit for it, rather than being
// asked for numbers they would have to guess at — a guessed declaration is
// worse than none, because it matches things it should not.
type Job struct {
	Name string

	// Relations the job touches, as "schema.table". A job that touches more
	// than it declared is the interesting case, not the reassuring one.
	Relations []string

	// RunsPerDay is roughly how often. Zero means unstated.
	RunsPerDay int

	// MaxRowsPerRun bounds what the job removes in one run, where a run is one
	// transaction — the same unit RunsPerDay counts.
	//
	// The two dimensions previously disagreed about what a run was: schedule
	// counted transactions per day while volume divided total rows by days, so
	// an accurate declaration was rejected by the very job it described.
	MaxRowsPerRun int

	// BatchSize is the modal transaction size when the job batches. Zero means
	// unstated, which also covers jobs that do not batch.
	BatchSize int
}

// Dimension is one axis of agreement between a declaration and what happened.
type Dimension struct {
	Name     string `json:"name"`
	Matched  bool   `json:"matched"`
	Stated   bool   `json:"stated"`
	Observed string `json:"observed"`
	Declared string `json:"declared"`
	Note     string `json:"note,omitempty"`
}

// Match is the whole comparison. There is deliberately no overall boolean and
// no score: collapsing four dimensions into one number is what would let a run
// that matched the easy dimensions borrow the credibility of the hard ones.
type Match struct {
	Job        string      `json:"job"`
	Dimensions []Dimension `json:"dimensions"`
}

// Matched counts dimensions that agreed; Stated counts those the declaration
// actually spoke to. Reporting both keeps "matched everything it claimed"
// distinct from "claimed almost nothing".
func (m Match) Matched() (matched, stated int) {
	for _, d := range m.Dimensions {
		if d.Stated {
			stated++
			if d.Matched {
				matched++
			}
		}
	}
	return matched, stated
}

// Summary renders the comparison for a human.
func (m Match) Summary() string {
	matched, stated := m.Matched()
	parts := make([]string, 0, len(m.Dimensions))
	for _, d := range m.Dimensions {
		switch {
		case !d.Stated:
			parts = append(parts, d.Name+"=unstated")
		case d.Matched:
			parts = append(parts, d.Name+"=match")
		default:
			parts = append(parts, d.Name+"=DIFFERS")
		}
	}
	return fmt.Sprintf("%s [%d/%d] %s", m.Job, matched, stated, strings.Join(parts, " "))
}

// Compare reports how a run of transactions lines up with a declared job.
func Compare(job Job, f features.Set) Match {
	m := Match{Job: job.Name}

	// Relations. An extra relation is the signal worth having: a purge that
	// suddenly touches a table it never declared is exactly the case where a
	// declaration should raise interest rather than lower it.
	if len(job.Relations) > 0 {
		declared := dedupe(job.Relations)
		observed := strings.Join(f.Relations, ",")
		want := strings.Join(declared, ",")
		d := Dimension{
			Name: "relations", Stated: true,
			Observed: observed, Declared: want,
			Matched: observed == want,
		}
		if !d.Matched {
			if extra := notIn(f.Relations, declared); len(extra) > 0 {
				d.Note = "touched relations the job never declared: " + strings.Join(extra, ",")
			} else {
				d.Note = "touched fewer relations than declared"
			}
		}
		m.Dimensions = append(m.Dimensions, d)
	} else {
		m.Dimensions = append(m.Dimensions, Dimension{Name: "relations"})
	}

	// Schedule. Compared against distinct days rather than a clock, because a
	// job that ran on four days looks like a schedule and one that ran once
	// does not, whatever time it happened at.
	if job.RunsPerDay > 0 {
		observed := f.Transactions
		if f.DistinctDays > 0 {
			observed = f.Transactions / f.DistinctDays
		}
		d := Dimension{
			Name: "schedule", Stated: true,
			Observed: fmt.Sprintf("%d runs across %d days", f.Transactions, f.DistinctDays),
			Declared: fmt.Sprintf("~%d per day", job.RunsPerDay),
			Matched:  f.DistinctDays > 0 && withinFactor(float64(observed), float64(job.RunsPerDay), 3),
		}
		if f.DistinctDays <= 1 {
			d.Matched = false
			d.Note = "seen on a single day; a declared schedule has not been demonstrated"
		}
		m.Dimensions = append(m.Dimensions, d)
	} else {
		m.Dimensions = append(m.Dimensions, Dimension{Name: "schedule"})
	}

	// Volume. The bound is a ceiling, so removing far less than declared still
	// matches: a quiet night is not suspicious.
	//
	// Compared against the LARGEST destructive transaction, not the mean. A
	// mean is not a ceiling: one ten-thousand-row transaction among nine
	// hundred one-row transactions averages to eleven and slips under a ceiling
	// of twenty, which is precisely the shape an attacker would choose. It also
	// means padding a run with ordinary commits cannot dilute the measure.
	if job.MaxRowsPerRun > 0 {
		d := Dimension{
			Name: "volume", Stated: true,
			Observed: fmt.Sprintf("largest transaction removed %d", f.MaxDestructive),
			Declared: fmt.Sprintf("at most %d per transaction", job.MaxRowsPerRun),
			Matched:  f.Transactions > 0 && f.MaxDestructive <= job.MaxRowsPerRun,
		}
		if !d.Matched {
			d.Note = "one transaction removed more than the job was declared to remove in a whole run"
		}
		// A truncate carries no row count, so nothing here can bound it. Say so
		// rather than let a run containing one report a comfortable number.
		if f.Truncates > 0 {
			// Appended, not assigned. Overwriting hid a real breach: a run that
			// removed fifty thousand rows against a ceiling of one hundred AND
			// contained a truncate reported only the truncate note, so the
			// breach appeared nowhere a human would read.
			d.Matched = false
			note := "the run contains truncations, whose row counts the stream does not carry; a row ceiling cannot bound them"
			if d.Note != "" {
				note = d.Note + "; also " + note
			}
			d.Note = note
			d.Observed += " (plus truncations, whose row counts are unknown)"
		}
		m.Dimensions = append(m.Dimensions, d)
	} else {
		m.Dimensions = append(m.Dimensions, Dimension{Name: "volume"})
	}

	// Shape. Matching a declared batch size is the easiest dimension to imitate
	// deliberately, which is precisely why it must not stand in for the others.
	if job.BatchSize > 0 {
		d := Dimension{
			Name: "shape", Stated: true,
			Observed: fmt.Sprintf("modal %d", f.ModalSize),
			Declared: fmt.Sprintf("~%d", job.BatchSize),
			Matched:  withinFactor(float64(f.ModalSize), float64(job.BatchSize), 2),
		}
		m.Dimensions = append(m.Dimensions, d)
	} else {
		m.Dimensions = append(m.Dimensions, Dimension{Name: "shape"})
	}

	return m
}

// dedupe sorts and removes repeats. A duplicated relation is an onboarding
// typo, and without this it made a declaration reject the job it described
// while reporting that the job "touched fewer relations than declared".
func dedupe(in []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func withinFactor(a, b, factor float64) bool {
	if a <= 0 || b <= 0 {
		return a == b
	}
	if a > b {
		a, b = b, a
	}
	return b/a <= factor
}

func notIn(observed, declared []string) []string {
	want := map[string]struct{}{}
	for _, d := range declared {
		want[d] = struct{}{}
	}
	var extra []string
	for _, o := range observed {
		if _, ok := want[o]; !ok {
			extra = append(extra, o)
		}
	}
	return extra
}
