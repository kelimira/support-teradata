package corpus

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

// Files renders the corpus to in-memory files, keyed by relative path.
//
// Rendering to memory rather than straight to disk is what lets the golden test
// assert that regenerating an unchanged corpus is a no-op: the comparison
// happens on bytes, without a write.
func Files(scenarios []Scenario) (map[string][]byte, error) {
	if err := Validate(scenarios); err != nil {
		return nil, err
	}

	ordered := make([]Scenario, len(scenarios))
	copy(ordered, scenarios)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].ID < ordered[j].ID })

	out := map[string][]byte{}
	manifest := Manifest{
		SchemaVersion:    ManifestSchemaVersion,
		GeneratorVersion: GeneratorVersion,
		Note:             ManifestNote,
	}

	for _, s := range ordered {
		b := s.Build()
		envelopes := b.Envelopes()

		// A scenario that generates nothing would sit in the corpus looking
		// like coverage. The partition-drop case is the deliberate exception
		// and says so through its outcome, not through silence.
		if len(envelopes) == 0 && s.Expect.Expect != OutcomeObservationWithGap {
			return nil, fmt.Errorf("scenario %q generated no envelopes", s.ID)
		}

		changes := 0
		for i, e := range envelopes {
			if err := e.Validate(); err != nil {
				return nil, fmt.Errorf("scenario %q envelope %d: %w", s.ID, i, err)
			}
			changes += len(e.Changes)
		}

		// A declared onset is ground truth for the boundary measurement, and
		// nothing checked it against the stream it labels. An onset of 5,120 on
		// a 121-envelope stream, with a commit time from 1999, passed every
		// test — which is the same vacuity the onset rule was added to prevent,
		// one level down.
		if err := validateOnset(s, envelopes); err != nil {
			return nil, err
		}
		if err := validateSpan(s, envelopes); err != nil {
			return nil, err
		}
		if err := validateRelationBudget(s, b.Tables(), envelopes); err != nil {
			return nil, err
		}

		var buf bytes.Buffer
		if err := evidence.WriteNDJSON(&buf, envelopes); err != nil {
			return nil, fmt.Errorf("scenario %q: %w", s.ID, err)
		}

		name := s.ID + ".ndjson"
		out[name] = buf.Bytes()

		manifest.Scenarios = append(manifest.Scenarios, Entry{
			ScenarioID:  s.ID,
			Description: s.Description,
			File:        name,
			Envelopes:   len(envelopes),
			Changes:     changes,
			Tables:      b.Tables(),
			TablesAfter: b.TablesAfter(),
			Hash:        hashOf(buf.Bytes()),
		})
		manifest.Expectations = append(manifest.Expectations, s.Expect)
	}

	// The manifest hash covers every scenario file, so a fixture edited by hand
	// is visible without re-reading each one.
	var combined bytes.Buffer
	for _, e := range manifest.Scenarios {
		combined.WriteString(e.Hash)
	}
	manifest.ContentHash = hashOf(combined.Bytes())

	rendered, err := marshalManifest(manifest)
	if err != nil {
		return nil, err
	}
	out["manifest.json"] = rendered
	return out, nil
}

func marshalManifest(m Manifest) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(m); err != nil {
		return nil, fmt.Errorf("marshal manifest: %w", err)
	}
	return buf.Bytes(), nil
}

// Write renders the corpus to a directory, removing files that no longer
// belong. A stale scenario left behind would keep contributing to every result
// computed from the directory.
func Write(dir string, scenarios []Scenario) error {
	files, err := Files(scenarios)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	existing, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range existing {
		if e.IsDir() {
			continue
		}
		if _, keep := files[e.Name()]; !keep {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				return err
			}
		}
	}

	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), content, 0o644); err != nil {
			return err
		}
	}
	return nil
}

// LoadManifest reads a written corpus manifest.
func LoadManifest(dir string) (Manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return Manifest{}, err
	}
	var m Manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return Manifest{}, fmt.Errorf("read manifest: %w", err)
	}
	return m, nil
}

// validateOnset checks a declared onset against the transactions it describes.
//
// Every field is checked against the stream rather than against itself: an
// index that exists, a commit time that matches the envelope at that index, a
// baseline count that matches what actually precedes it, and a transaction that
// is actually destructive. A label that has quietly stopped describing its
// fixture is worse than no label, because a measurement is computed from it.
func validateOnset(s Scenario, envelopes []evidence.Envelope) error {
	onset := s.Expect.Onset
	if onset == nil {
		return nil
	}

	if onset.TransactionIndex < 0 || onset.TransactionIndex >= len(envelopes) {
		return fmt.Errorf("scenario %q declares an onset at transaction %d, but the stream has %d",
			s.ID, onset.TransactionIndex, len(envelopes))
	}

	at := envelopes[onset.TransactionIndex]
	if got := at.CommitTime.String(); got != onset.CommitTime {
		return fmt.Errorf("scenario %q declares an onset at %s, but transaction %d committed at %s",
			s.ID, onset.CommitTime, onset.TransactionIndex, got)
	}

	// The baseline is what precedes the onset. Declaring a different number
	// would make every "how much ordinary traffic came first" statement wrong.
	if onset.BaselineTransactions != onset.TransactionIndex {
		return fmt.Errorf("scenario %q declares %d baseline transactions but its onset is at index %d; "+
			"the baseline is what precedes the onset",
			s.ID, onset.BaselineTransactions, onset.TransactionIndex)
	}

	destructive := false
	for _, c := range at.Changes {
		if c.Operation == evidence.OpDelete || c.Operation == evidence.OpTruncate {
			destructive = true
			break
		}
	}
	if !destructive {
		return fmt.Errorf("scenario %q declares its onset at transaction %d, which destroys nothing",
			s.ID, onset.TransactionIndex)
	}
	return nil
}

// validateSpan checks a claimed calendar span against the transactions.
func validateSpan(s Scenario, envelopes []evidence.Envelope) error {
	if s.Expect.SpansDays <= 0 {
		return nil
	}
	days := map[string]struct{}{}
	for _, e := range envelopes {
		days[e.CommitTime.String()[:10]] = struct{}{}
	}
	if len(days) != s.Expect.SpansDays {
		return fmt.Errorf("scenario %q claims to span %d days but its transactions fall on %d",
			s.ID, s.Expect.SpansDays, len(days))
	}
	return nil
}
