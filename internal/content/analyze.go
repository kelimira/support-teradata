package content

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// The defaults the agent runs with. MinBytes and MaxBytes are the measured
// floor and the most worth sending, as cmd/quell-classify uses them; the
// held bytes bound memory, and one column holds twice what is sent so the
// sample still spans the window after the last thinning.
const (
	DefaultMinBytes    = 2048
	DefaultMaxBytes    = 64 << 10
	DefaultColumnBytes = 2 * DefaultMaxBytes
	DefaultTotalBytes  = 4 << 20
	DefaultTimeout     = 60 * time.Second
)

// Detector is the one call the analyser makes. *ed.Client satisfies it.
type Detector interface {
	AnalyzeFile(ctx context.Context, path string, p ed.Parameters) (ed.Result, error)
}

// Analyzer asks Elastio's encryption detector about the values a window
// rewrote.
//
// ED reads a file by its path on its own filesystem, so each sample is written
// to Dir -- a directory the detector shares, local to the task and never the
// ledger's durable storage -- read once, and removed whether or not the
// detector answered. Nothing else of the values outlives the call.
type Analyzer struct {
	Detector Detector
	Dir      string
	// MinBytes is GATE 2 and ED's cs_threshold: below it the detector cannot
	// reach a verdict, so nothing smaller is sent.
	MinBytes int
	// MaxBytes is the most sent per column, sampled across the window.
	MaxBytes int
	// Timeout bounds one file.
	Timeout time.Duration
}

// Verdicts are what the detector said about one window.
type Verdicts struct {
	// Encrypted is what the rule stage receives. Only ENCRYPTED is carried:
	// a verdict may raise a finding and may never withhold one.
	Encrypted []rules.EncryptedColumn
	// Asked is how many columns were sent, and Answers every classification
	// by column, for the log line that says what happened.
	Asked   int
	Answers map[string]string
}

// Analyze asks about each column worth asking about. An error means the
// detector could not be asked or could not see a file, and the window is then
// judged as it would be with no detector: nothing is raised, nothing is
// withheld.
func (a Analyzer) Analyze(ctx context.Context, values map[Column][]string, thinned map[Column]bool, rewritten map[string]bool) (Verdicts, error) {
	blobs := Blobs(values, thinned, rewritten, a.MinBytes, a.MaxBytes)
	v := Verdicts{Asked: len(blobs), Answers: map[string]string{}}
	for i, b := range blobs {
		r, err := a.ask(ctx, i, b)
		if err != nil {
			return Verdicts{Asked: v.Asked, Answers: v.Answers}, fmt.Errorf("%s.%s: %w", b.Relation, b.Column, err)
		}
		v.Answers[b.Relation+"."+b.Column] = string(r.Classification)
		switch r.Classification {
		case ed.Encrypted:
			v.Encrypted = append(v.Encrypted, rules.EncryptedColumn{
				Relation: b.Relation, Column: b.Column, Rows: b.Rows, Sampled: b.Sampled,
			})
		case ed.FileNotFound:
			return Verdicts{Asked: v.Asked, Answers: v.Answers},
				fmt.Errorf("%s.%s: the encryption detector cannot see %s; it must share this directory at the same path", b.Relation, b.Column, a.Dir)
		}
	}
	return v, nil
}

// PlaceCommits sets each encrypted column's FirstCommit and LastCommit from
// the span of commits its values came from, looked up among the window's
// transactions. A span whose commit the window does not hold leaves that end
// absent rather than guessed. Returns the same slice, filled in.
func PlaceCommits(enc []rules.EncryptedColumn, spans map[Column]Span, window []evidence.Envelope) []rules.EncryptedColumn {
	if len(enc) == 0 || len(spans) == 0 {
		return enc
	}
	byOrdinal := make(map[uint64]evidence.Envelope, len(window))
	for _, e := range window {
		byOrdinal[e.Commit.Ordinal] = e
	}
	point := func(ordinal uint64) *rules.Point {
		e, ok := byOrdinal[ordinal]
		if !ok {
			return nil
		}
		p := rules.Point{TransactionRef: e.TransactionRef, CommitPosition: e.Commit.Raw}
		if !e.CommitTime.IsZero() {
			p.CommitTime = e.CommitTime.String()
		}
		return &p
	}
	for i := range enc {
		sp, ok := spans[Column{Relation: enc[i].Relation, Column: enc[i].Column}]
		if !ok {
			continue
		}
		enc[i].FirstCommit, enc[i].LastCommit = point(sp.First), point(sp.Last)
	}
	return enc
}

func (a Analyzer) ask(ctx context.Context, i int, b Blob) (ed.Result, error) {
	f, err := os.CreateTemp(a.Dir, fmt.Sprintf("window-%d-*.bin", i))
	if err != nil {
		return ed.Result{}, err
	}
	path := f.Name()
	defer os.Remove(path)
	if _, err := f.Write(b.data); err != nil {
		f.Close()
		return ed.Result{}, err
	}
	if err := f.Close(); err != nil {
		return ed.Result{}, err
	}
	if path, err = filepath.Abs(path); err != nil {
		return ed.Result{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, a.Timeout)
	defer cancel()
	return a.Detector.AnalyzeFile(ctx, path, ed.Parameters{CSThreshold: int32(a.MinBytes)})
}

// AnalyzeCompleteColumn tests every supplied value without sampling. Callers
// bound the chunk before passing it; decoding matches replication analysis.
func (a Analyzer) AnalyzeCompleteColumn(ctx context.Context, col Column, values []string) (ed.Result, error) {
	var data []byte
	for _, value := range values {
		raw, _ := decodeValue(value)
		data = append(data, raw...)
	}
	if len(data) > a.MaxBytes {
		return ed.Result{}, fmt.Errorf("complete column chunk exceeds detector limit")
	}
	result, err := a.ask(ctx, 0, Blob{Relation: col.Relation, Column: col.Column, Rows: len(values), data: data})
	if err == nil && result.Classification == ed.FileNotFound {
		return result, fmt.Errorf("the encryption detector cannot see the scan chunk; it must share %s at the same path", a.Dir)
	}
	return result, err
}

// ValueBytes is the size after undoing supported transport encodings.
func ValueBytes(value string) int {
	raw, _ := decodeValue(value)
	return len(raw)
}
