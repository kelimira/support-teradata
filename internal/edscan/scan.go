package edscan

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
)

// Scan reads the tables of work through eng and returns what the detector said.
// Limits are checked before the engine is touched. The hard deadline bounds the
// scan, any snapshot age, locks held on the database, and spool use.
func Scan(ctx context.Context, eng Engine, work Work, analyzer content.Analyzer, update func(Update) error) (Report, error) {
	if work.ScanType == "" {
		work.ScanType = "encryption"
	}
	report := Report{ScanType: work.ScanType, Outcome: "clean", Coverage: "complete", StartedAt: time.Now().UTC(), DetectorVersion: "not reported by detector", Tables: []TableResult{}}
	if work.BatchRows < 16 || work.BatchRows > 256 || work.PauseMS < 0 || work.PauseMS > 5000 || work.MaxSeconds < 30 || work.MaxSeconds > 3600 {
		return report, errors.New("scan limits outside deployment bounds")
	}
	if work.ScanType != "encryption" && work.ScanType != "corruption" {
		return report, errors.New("unsupported scan type")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(work.MaxSeconds)*time.Second)
	defer cancel()
	s, err := eng.Open(ctx, work)
	if err != nil {
		return report, err
	}
	defer s.Abort()
	report.Consistency, report.SnapshotAt = s.Consistency(), s.SnapshotAt()
	// Use the database clock for all successful scan observation times. Mixing
	// database time with the host clock can invert the interval when their
	// clocks differ.
	if report.SnapshotAt != nil {
		report.StartedAt = *report.SnapshotAt
	} else if report.StartedAt, err = s.Now(ctx); err != nil {
		return report, err
	}
	totals := Update{Lease: work.Lease, Status: "scanning"}
	for _, table := range work.Tables {
		result, scanErr := scanTable(ctx, s, table, work, analyzer, func(rows, bytes int64) error {
			totals.RowsScanned += rows
			totals.BytesScanned += bytes
			return update(totals)
		})
		if scanErr != nil {
			result.Outcome = "inconclusive"
			result.Detail = scanErr.Error()
		}
		report.Tables = append(report.Tables, result)
		if result.incomplete {
			report.Coverage = "partial"
		}
		if scanErr != nil {
			report.Coverage = "partial"
			report.Outcome = "inconclusive"
			report.CompletedAt = time.Now().UTC()
			return report, scanErr
		}
		if result.Outcome == "detected" {
			report.Outcome = "detected"
		} else if result.Outcome != "clean" && report.Outcome != "detected" {
			report.Outcome = "inconclusive"
		}
		totals.TablesCompleted++
		if err = update(totals); err != nil {
			return report, err
		}
	}
	if report.CompletedAt, err = s.Now(ctx); err != nil {
		return report, err
	}
	return report, s.Finish(ctx)
}

// pauseFor is the delay after a batch: PauseMS, or the batch's own duration when
// that was longer, so slow batches lower the duty cycle. Never more than 5 s.
func pauseFor(pauseMS int, elapsed time.Duration) time.Duration {
	pause := time.Duration(pauseMS) * time.Millisecond
	if pauseMS > 0 && elapsed > pause {
		pause = elapsed
	}
	return min(pause, 5*time.Second)
}

func scanTable(ctx context.Context, s Session, table Table, work Work, a content.Analyzer, progress func(int64, int64) error) (result TableResult, err error) {
	result = TableResult{Schema: table.Schema, Name: table.Name, Outcome: "clean"}
	if work.ScanType == "corruption" {
		result.Outcome = "inconclusive"
		result.Detail = "The detector does not provide a corruption all-clear verdict."
	}
	reader, err := s.Table(ctx, table)
	if err != nil {
		return result, err
	}
	closed := false
	defer func() {
		if !closed { // error path: the engine may already be unusable, so the failure is not reported
			c, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			_ = reader.Close(c)
		}
	}()
	columns := reader.Columns()
	skipped := reader.SkippedColumns()
	defer func() {
		if len(skipped) > 0 && err == nil {
			note := "Skipped columns that cannot hold ciphertext: " + strings.Join(skipped, ", ") + "."
			result.Detail = strings.TrimSpace(result.Detail + " " + note)
		}
	}()
	if len(columns) == 0 {
		// Nothing here can hold ciphertext or a damaged document.
		closed = true
		result.Detail = strings.TrimSpace(result.Detail + " No character or byte columns.")
		return result, reader.Close(ctx)
	}
	buffers := map[content.Column][]string{}
	sizes := map[content.Column]int{}
	flush := func(col content.Column, final bool) error {
		end, retained := len(buffers[col]), 0
		if !final {
			for end > 0 && retained < a.MinBytes {
				end--
				retained += content.ValueBytes(buffers[col][end])
			}
			if sizes[col]-retained < a.MinBytes {
				return nil
			}
		}
		if sizes[col] == 0 {
			return nil
		}
		if sizes[col] < a.MinBytes {
			result.incomplete = true
			result.Outcome = merge(result.Outcome, "inconclusive")
			if result.Outcome != "detected" {
				result.Detail = fmt.Sprintf("Column %s contains %d bytes, below the detector minimum of %d bytes.", col.Column, sizes[col], a.MinBytes)
			}
			return nil
		}
		// Keep a testable tail across batches; never sample complete scan chunks.
		chunkAnalyzer := a
		chunkAnalyzer.MaxBytes = content.DefaultMaxBytes + maxCell
		verdict, e := chunkAnalyzer.AnalyzeCompleteColumn(ctx, col, buffers[col][:end])
		if e != nil {
			return e
		}
		answer := string(verdict.Classification)
		if answer == string(ed.Encrypted) {
			result.Outcome = "detected"
			result.Detail = "Encrypted values found in column " + col.Column
		} else if answer != string(ed.NotEncrypted) {
			result.incomplete = true
			result.Outcome = merge(result.Outcome, "inconclusive")
			if result.Outcome != "detected" {
				result.Detail = "ED could not classify all column data."
			}
		}
		buffers[col] = append([]string(nil), buffers[col][end:]...)
		sizes[col] = retained
		return nil
	}
	for {
		batchStart := time.Now()
		rows, e := reader.Next(ctx, work.BatchRows)
		if e != nil {
			return result, e
		}
		batchRows, batchBytes := int64(0), int64(0)
		for _, row := range rows {
			batchRows++
			for i, column := range columns {
				name := column.Name
				cell := row[i]
				if cell.Oversized {
					result.incomplete = true
					result.Outcome = merge(result.Outcome, "inconclusive")
					if result.Outcome != "detected" {
						result.Detail = "Oversized values were excluded to bound resource use."
					}
				}
				if cell.Value == nil {
					continue
				}
				v := *cell.Value
				// Size the same decoded bytes the encryption analyzer will test.
				bytes := content.ValueBytes(v)
				if bytes == 0 {
					continue
				}
				if work.ScanType == "corruption" {
					answer, analyzeErr := analyzeCorruption(ctx, a, v, column.Binary)
					if analyzeErr != nil {
						return result, analyzeErr
					}
					result.Outcome = merge(result.Outcome, answer)
					if answer == "detected" {
						result.Detail = "Corrupted values found in column " + name
					}
					if answer == "inconclusive" {
						result.incomplete = true
						if result.Outcome != "detected" {
							result.Detail = "The detector does not provide a corruption all-clear verdict for these values."
						}
					}
					batchBytes += int64(bytes)
					continue
				}
				col := content.Column{Relation: table.Schema + "." + table.Name, Column: name}
				buffers[col] = append(buffers[col], v)
				sizes[col] += bytes
				batchBytes += int64(bytes)
				if sizes[col] >= content.DefaultMaxBytes {
					if e = flush(col, false); e != nil {
						return result, e
					}
				}
			}
		}
		result.RowsScanned += batchRows
		result.BytesScanned += batchBytes
		// The reader's batch is complete before ED or HTTP work, keeping its protocol usable.
		for col := range buffers {
			if sizes[col] >= maxCell {
				if e = flush(col, false); e != nil {
					return result, e
				}
			}
		}
		// Accumulate progress in the callback; the worker rate limits HTTP reporting.
		if e = progress(batchRows, batchBytes); e != nil {
			return result, e
		}
		if batchRows == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(pauseFor(work.PauseMS, time.Since(batchStart))):
		}
	}
	for col := range buffers {
		if err = flush(col, true); err != nil {
			return result, err
		}
	}
	closed = true
	return result, reader.Close(ctx)
}
func merge(current, next string) string {
	if current == "detected" || (current == "inconclusive" && next == "clean") {
		return current
	}
	return next
}
