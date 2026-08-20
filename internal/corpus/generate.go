package corpus

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/kelimira/quell/internal/evidence"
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
