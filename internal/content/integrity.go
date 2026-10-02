package content

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/rules"
)

// Corruption checks need intact values. Concatenation and sampling destroy
// format boundaries and may turn valid documents into apparent corruption.
func (a Analyzer) AnalyzeCorruptionValue(ctx context.Context, value string, binaryValue bool) (string, error) {
	data := []byte(value)
	suffix := ".txt"
	if binaryValue {
		suffix = ".bin"
		if !strings.HasPrefix(value, `\x`) {
			return "", errors.New("bytea must use hex output for corruption scans")
		}
		var err error
		data, err = hex.DecodeString(value[2:])
		if err != nil {
			return "", err
		}
	}
	f, err := os.CreateTemp(a.Dir, "corruption-*"+suffix)
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err != nil {
		_ = f.Close()
		return "", err
	}
	if err = f.Close(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, a.Timeout)
	defer cancel()
	path, err := filepath.Abs(f.Name())
	if err != nil {
		return "", err
	}
	result, err := a.Detector.AnalyzeFile(ctx, path, ed.Parameters{EnableCorruptionDetection: true, MaxCorruptionRead: 1 << 20})
	if err != nil {
		return "", err
	}
	if result.Classification == ed.Corrupt {
		return "detected", nil
	}
	// AnalyzeFile supplies no independent corruption all-clear verdict.
	return "inconclusive", nil
}

type IntegrityValue struct {
	Value  string
	Binary bool
	RowID  string
	Commit uint64
}

// AnalyzeIntegrity bounds total work per replication window independently of
// encryption. Earlier positive verdicts survive an unavailable detector or a
// deadline. Every reported count is confirmed damaged values, not table rows.
func (a Analyzer) AnalyzeIntegrity(ctx context.Context, values map[Column][]IntegrityValue) ([]rules.CorruptedColumn, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cols := make([]Column, 0, len(values))
	for col := range values {
		cols = append(cols, col)
	}
	sortColumns(cols)
	var out []rules.CorruptedColumn
	for _, col := range cols {
		count := 0
		rows := map[string]bool{}
		commits := map[uint64]bool{}
		known := true
		result := func() rules.CorruptedColumn {
			c := rules.CorruptedColumn{Relation: col.Relation, Column: col.Column, Values: count, Sampled: true, RowsKnown: known}
			for row := range rows {
				c.RowIDs = append(c.RowIDs, row)
			}
			for commit := range commits {
				c.Commits = append(c.Commits, commit)
			}
			return c
		}
		for _, value := range values[col] {
			verdict, err := a.AnalyzeCorruptionValue(ctx, value.Value, value.Binary)
			if verdict == "detected" {
				count++
				if value.RowID == "" {
					known = false
				} else {
					rows[value.RowID] = true
				}
				if value.Commit > 0 {
					commits[value.Commit] = true
				}
			}
			if err != nil {
				if count > 0 {
					out = append(out, result())
				}
				return out, errors.New("replicated-value integrity analysis did not complete")
			}
		}
		if count > 0 {
			out = append(out, result())
		}
	}
	return out, nil
}
