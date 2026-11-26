package rules

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/features"
)

// Profile is what one database's own ordinary traffic taught the deletion
// detector during a learning period: which relations routinely lose most of
// their contents in one window, and how many rows they lose when they do.
//
// It exists for one measured false positive. On blue-stack dev's catalog,
// 37 days of benign traffic raised 97 HIGH findings, and EVERY one of them was a
// queue, lease or observation buffer of one to ten rows whose whole contents are
// replaced each window (ingest_cloud_connector_leases, incident_observations,
// asset_health_queue). "100% of a relation" is the normal state of such a
// table, and no fixed proportion threshold can know that; the table's own
// history can.
//
// WHAT IT LEARNS IS PER RELATION, NOT PER HOUR. A time-of-day baseline would
// learn a shape the median database does not have (docs/design/features.md
// §6.9). This learns a property of a table, which every database has.
//
// It is counts and relation names only (invariant 11): no key, no value.
//
// A profile is frozen once the learning period ends. Learning from windows the
// profile itself explained would let the ceiling creep: each suppressed window
// at twice the last maximum would double it, and an attacker ramping slowly
// would teach the detector to accept a wipe. Re-learning is an explicit act.
type Profile struct {
	Version int `json:"version"`

	// LearnFor is how long the learning period lasts, measured in COMMIT time
	// from the first window learned (invariant 1). Until is Since+LearnFor.
	LearnFor time.Duration `json:"learn_for_ns"`
	Since    time.Time     `json:"since"`
	Until    time.Time     `json:"until"`

	// Through is the ordinal of the last window end learned, so a window
	// re-judged after a restart is not counted twice (invariant 3). A new
	// profile starts it at what the ledger already held (windower), so
	// evidence from before the profile existed cannot start the period at
	// its own, older commit time.
	Through uint64 `json:"through"`
	Windows int    `json:"windows"`

	// Frozen is set by the first window at or past Until, and kept. Commit
	// times are not strictly ordered by commit position, so a later window
	// may carry an earlier time; without this it would reopen learning on an
	// enforcing profile.
	Frozen bool `json:"frozen,omitempty"`

	Relations map[string]*LearnedRelation `json:"relations"`
}

// LearnedRelation is one relation's history over the learning period.
type LearnedRelation struct {
	// Windows is how many learned windows removed stored rows from it.
	Windows int `json:"windows"`
	// Emptied is how many of those removed at least the reporting threshold
	// of the table: the windows that would have raised a finding.
	Emptied int `json:"emptied"`
	// MaxStored is the most stored rows (deleted minus churned) it lost in
	// one learned window.
	MaxStored int `json:"max_stored"`
}

// checkLearnedTurnover names the profile's discriminator in a finding.
const checkLearnedTurnover = "learned-turnover"

// ProfileVersion is bumped when what a profile file means changes. Version 2
// learns nothing the ledger held before the profile; a version 1 file may have
// started its period at such a window, so it is read as unreadable and learning
// starts again.
const ProfileVersion = 2

// MinEmptied is how many learned windows must have emptied a relation before
// the profile will call that ordinary. One emptying is an event; three is a
// habit. On dev catalog the lease table emptied in 51 of 53 learned windows.
const MinEmptied = 3

// CeilingMargin is how far past its learned maximum a relation may go and still
// be explained. A queue's depth varies; a wipe of a table that holds data is
// not a queue having a busy hour. Past the ceiling the relation is judged
// exactly as it would be with no profile.
const CeilingMargin = 2

// DefaultLearnFor is the default learning period: two weekly cycles.
const DefaultLearnFor = 14 * 24 * time.Hour

// NewProfile starts a learning period of the given length.
func NewProfile(learnFor time.Duration) *Profile {
	return &Profile{Version: ProfileVersion, LearnFor: learnFor, Relations: map[string]*LearnedRelation{}}
}

// Enforcing reports whether a window that ended at commit time last is judged
// with the profile. A profile that has learned nothing never enforces.
func (p *Profile) Enforcing(last time.Time) bool {
	return p != nil && p.Windows > 0 && (p.Frozen || !last.Before(p.Until))
}

// Relearn changes the length of a period that is still learning, so a new
// ELASTIO_DBMON_LEARN_DAYS takes effect on restart. It returns false, and
// changes nothing, once the profile is frozen.
func (p *Profile) Relearn(learnFor time.Duration) bool {
	if p.Frozen {
		return false
	}
	p.LearnFor = learnFor
	if p.Windows > 0 {
		p.Until = p.Since.Add(learnFor)
	}
	return true
}

// Observe learns one accepted window from its deletion finding. through is the
// window's last commit ordinal and last its commit time. It returns false when
// the window was not learned: already learned, or past the learning period.
//
// It learns from the finding rather than the evidence because the finding
// already carries the per-relation breakdown the rules judged, so what is
// learned is exactly what a later window is compared against.
func (p *Profile) Observe(f Finding, through uint64, last time.Time, threshold float64) bool {
	if p.Frozen || through <= p.Through {
		return false
	}
	if p.Windows == 0 {
		p.Since, p.Until = last, last.Add(p.LearnFor)
	}
	if !last.Before(p.Until) {
		p.Frozen = true
		return false
	}
	p.Through = through
	p.Windows++
	for _, d := range f.Tables {
		// A refilled relation is explained already and a truncate carries no
		// count, so neither says how many rows this relation normally loses.
		if d.Refilled || d.Truncated {
			continue
		}
		stored := storedRemoved(d)
		if stored == 0 {
			continue
		}
		r := p.Relations[d.Relation]
		if r == nil {
			r = &LearnedRelation{}
			p.Relations[d.Relation] = r
		}
		r.Windows++
		if stored > r.MaxStored {
			r.MaxStored = stored
		}
		if d.SizeKnown && unexplainedShare(d) >= threshold {
			r.Emptied++
		}
	}
	return true
}

// explains reports whether the profile accounts for what this window did to
// one relation, with the sentence that says why or why not.
func (p *Profile) explains(d features.RelationDestruction) (bool, string) {
	r := p.Relations[d.Relation]
	stored := storedRemoved(d)
	switch {
	case r == nil:
		return false, fmt.Sprintf("%s never lost stored rows while learning", d.Relation)
	case r.Emptied < MinEmptied:
		return false, fmt.Sprintf("%s was emptied in %d learned window(s), fewer than %d", d.Relation, r.Emptied, MinEmptied)
	case stored > CeilingMargin*r.MaxStored:
		return false, fmt.Sprintf("%s lost %d stored rows, more than %d times its learned maximum of %d", d.Relation, stored, CeilingMargin, r.MaxStored)
	}
	return true, fmt.Sprintf("%s routinely empties (%d of %d learned windows) and lost %d stored rows, within %d times its learned maximum of %d",
		d.Relation, r.Emptied, r.Windows, stored, CeilingMargin, r.MaxStored)
}

// plainExplanation is the whole explanation of a learned suppression, written
// for a security reader rather than an engineer: why there is no alert, with the
// numbers that make it checkable. The check's Detail keeps the engineering form.
func (p *Profile) plainExplanation(f features.Set, learned map[string]bool) string {
	var b strings.Builder
	fmt.Fprintf(&b, "No alert. %s deleted", plural(f.Deletes, "row"))
	churned, truncated := 0, 0
	for _, d := range f.Destroyed {
		churned += min(d.RowsChurned, d.RowsDeleted)
		if d.Truncated {
			truncated++
		}
	}
	if churned > 0 {
		fmt.Fprintf(&b, ", %d of them added in the same monitoring window", churned)
	}
	if truncated > 0 {
		fmt.Fprintf(&b, ", and %s truncated", plural(truncated, "table"))
	}
	fmt.Fprintf(&b, ". This is normal for this database, learned from its own activity from %s.", p.period())
	for _, d := range sortedDestroyed(f) {
		if !learned[d.Relation] && !contains(f.UnrefilledRelations, d.Relation) {
			// Refill shows rows came back in; after a truncate it cannot show they are the same rows.
			fmt.Fprintf(&b, " %s: refilled in the same monitoring window, which is a reload.", d.Relation)
		}
	}
	b.WriteString(p.learnedTables(f, learned))
	return b.String()
}

// learnedNote is added to a verdict reached on the other tables of a window, so
// a reader sees why the learned tables were not counted.
func (p *Profile) learnedNote(f features.Set, learned map[string]bool) string {
	return fmt.Sprintf(" Not counted: tables this database empties as part of normal work, learned from %s.%s",
		p.period(), p.learnedTables(f, learned))
}

// learnedTables says, per learned table, what learning saw and what this window
// did, in rows the table held before the window: the unit the profile learned.
func (p *Profile) learnedTables(f features.Set, learned map[string]bool) string {
	var b strings.Builder
	for _, d := range sortedDestroyed(f) {
		if !learned[d.Relation] {
			continue
		}
		r := p.Relations[d.Relation]
		fmt.Fprintf(&b, " %s: most of it was deleted %s while learning, never more than %s at one time; this time %d.",
			d.Relation, plural(r.Emptied, "time"), plural(r.MaxStored, "row"), storedRemoved(d))
	}
	fmt.Fprintf(&b, " A loss of more than %d times the most seen while learning is checked as usual.", CeilingMargin)
	return b.String()
}

func (p *Profile) period() string {
	return p.Since.UTC().Format("2 Jan 2006") + " to " + p.Until.UTC().Format("2 Jan 2006")
}

func sortedDestroyed(f features.Set) []features.RelationDestruction {
	ds := append([]features.RelationDestruction(nil), f.Destroyed...)
	sort.Slice(ds, func(i, j int) bool { return ds[i].Relation < ds[j].Relation })
	return ds
}

// profileCheck sorts the relations nothing else explained into those the
// profile explains and those it does not. learned is nil when nothing is.
//
// It is asked only about relations at or above the threshold, or of unknown
// size. A learned relation that lost little is judged as any other, so the
// verdict stays below_threshold rather than reading as a suppression.
func profileCheck(p *Profile, f features.Set, unexplained []string, threshold float64) (c Check, learned map[string]bool) {
	c = Check{Name: checkLearnedTurnover, Applied: true}
	byRelation := make(map[string]features.RelationDestruction, len(f.Destroyed))
	for _, d := range f.Destroyed {
		byRelation[d.Relation] = d
	}
	var yes, no []string
	for _, rel := range unexplained {
		d, ok := byRelation[rel]
		if !ok || d.Truncated {
			no = append(no, rel+" carried no row count to compare")
			continue
		}
		if d.SizeKnown && unexplainedShare(d) < threshold {
			continue
		}
		ok, why := p.explains(d)
		if ok {
			if learned == nil {
				learned = map[string]bool{}
			}
			learned[rel] = true
			yes = append(yes, why)
		} else {
			no = append(no, why)
		}
	}
	sort.Strings(yes)
	sort.Strings(no)
	c.Suppresses = len(learned) > 0 && len(learned) == len(unexplained)
	c.Detail = fmt.Sprintf("profile learned over %d windows from %s to %s", p.Windows,
		p.Since.UTC().Format(time.RFC3339), p.Until.UTC().Format(time.RFC3339))
	if len(yes) > 0 {
		c.Detail += "; explained: " + strings.Join(yes, "; ")
	}
	if len(no) > 0 {
		c.Detail += "; not explained: " + strings.Join(no, "; ")
	}
	return c, learned
}

// LoadProfile reads a profile file. A missing file is (nil, nil): no profile
// yet, which is a fresh learning period, not an error.
func LoadProfile(path string) (*Profile, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read profile: %w", err)
	}
	var p Profile
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, fmt.Errorf("read profile %s: %w", path, err)
	}
	if p.Version != ProfileVersion {
		return nil, fmt.Errorf("read profile %s: version %d, want %d", path, p.Version, ProfileVersion)
	}
	if p.Relations == nil {
		p.Relations = map[string]*LearnedRelation{}
	}
	return &p, nil
}

// Save writes the profile atomically and durably: a crash leaves the old file
// or the new one, never a torn one.
func (p *Profile) Save(path string) error {
	b, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("encode profile: %w", err)
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write profile: %w", err)
	}
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("write profile: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("write profile: %w", err)
	}
	// The rename reaches the disk only with its directory, as in the ledger's prune.
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}
