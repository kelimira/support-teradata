package windower

import (
	"time"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// enforcedProfile returns the profile a window ending at commit time last is
// judged with, or nil while the profile is still learning or turned off.
func (w *Windower) enforcedProfile(last time.Time) *rules.Profile {
	p := w.loadProfile()
	if !p.Enforcing(last) {
		return nil
	}
	return p
}

// learn teaches the profile one window the server has ACCEPTED. Learning
// before acceptance would count a window the server never stored, and a
// window re-judged after a restart is skipped by its position (invariant 3).
func (w *Windower) learn(findings []rules.Finding, to evidence.Position, last time.Time, threshold float64) {
	p := w.loadProfile()
	if p == nil {
		return
	}
	for _, f := range findings {
		if f.Detector != rules.DetectorBulkDeletion {
			continue
		}
		wasFrozen := p.Frozen
		if !p.Observe(f, to.Ordinal, last, threshold) {
			if p.Frozen && !wasFrozen {
				w.saveProfile(p)
			}
			if p.Enforcing(last) && !w.profileAnnounced {
				w.profileAnnounced = true
				w.logf("the learning period ended at %s after %d windows; findings are judged against what this database's own traffic taught",
					p.Until.UTC().Format(time.RFC3339), p.Windows)
			}
			return
		}
		w.saveProfile(p)
		return
	}
}

// saveProfile keeps the profile beside the ledger. On failure it is kept in
// memory and lost on restart, which starts a new learning period: the safe
// direction, since a learning agent judges exactly as one with no profile.
func (w *Windower) saveProfile(p *rules.Profile) {
	if w.ProfilePath == "" {
		return
	}
	if err := p.Save(w.ProfilePath); err != nil {
		w.logf("keeping the learned profile at %s: %v", w.ProfilePath, err)
	}
}

// loadProfile returns the profile, reading the one a previous process left
// the first time it is asked. Nil when learning is turned off.
func (w *Windower) loadProfile() *rules.Profile {
	if w.LearnFor <= 0 {
		return nil
	}
	if w.profile != nil {
		return w.profile
	}
	if w.ProfilePath != "" {
		p, err := rules.LoadProfile(w.ProfilePath)
		if err != nil {
			w.logf("the learned profile is unreadable and learning starts again: %v", err)
		}
		if p != nil {
			if p.LearnFor != w.LearnFor && !p.Relearn(w.LearnFor) {
				w.logf("the learned profile at %s was frozen after %s; the configured learning period no longer applies. Remove the file to learn again",
					w.ProfilePath, p.LearnFor)
			}
			w.profile = p
			return p
		}
	}
	w.profile = rules.NewProfile(w.LearnFor)
	return w.profile
}
