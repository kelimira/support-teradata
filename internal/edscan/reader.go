package edscan

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/jackc/pgx/v5"
)

const maxCell = 8 << 10
const maxColumns = 64

// Discover consults catalogs only. Estimates are never COUNT(*) or ANALYZE.
// Leaf partitions appear individually so selecting a parent cannot double scan them.
func Discover(ctx context.Context, conn *pgx.Conn) ([]Table, error) {
	rows, err := conn.Query(ctx, `SELECT c.oid::text,n.nspname,c.relname,
 CASE WHEN c.reltuples<0 THEN NULL ELSE c.reltuples::bigint END,
 pg_total_relation_size(c.oid), has_table_privilege(c.oid,'SELECT')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE c.relkind='r' AND n.nspname NOT IN ('pg_catalog','information_schema')
 AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname,c.relname LIMIT 5001`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	tables := []Table{}
	for rows.Next() {
		var t Table
		if err = rows.Scan(&t.ID, &t.Schema, &t.Name, &t.Rows, &t.Bytes, &t.Readable); err != nil {
			return nil, err
		}
		tables = append(tables, t)
	}
	if len(tables) > 5000 {
		return nil, errors.New("more than 5000 tables; narrow this database before discovery")
	}
	return tables, rows.Err()
}

// Scan uses a read-only consistent snapshot and a bounded cursor, never OFFSET.
// The hard deadline bounds snapshot age, locks, and interference with vacuum.
func Scan(ctx context.Context, conn *pgx.Conn, work Work, analyzer content.Analyzer, update func(Update) error) (Report, error) {
	if work.ScanType == "" {
		work.ScanType = "encryption"
	}
	report := Report{ScanType: work.ScanType, Outcome: "clean", Coverage: "complete", Consistency: "snapshot", StartedAt: time.Now().UTC(), DetectorVersion: "not reported by detector", Tables: []TableResult{}}
	if work.BatchRows < 16 || work.BatchRows > 256 || work.PauseMS < 0 || work.PauseMS > 5000 || work.MaxSeconds < 30 || work.MaxSeconds > 3600 {
		return report, errors.New("scan limits outside deployment bounds")
	}
	if work.ScanType != "encryption" && work.ScanType != "corruption" {
		return report, errors.New("unsupported scan type")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(work.MaxSeconds)*time.Second)
	defer cancel()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return report, err
	}
	defer func() {
		c, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_ = tx.Rollback(c)
	}()
	if _, err = tx.Exec(ctx, `SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='250ms'; SET LOCAL idle_in_transaction_session_timeout='90s'; SET LOCAL max_parallel_workers_per_gather=0; SET LOCAL work_mem='1MB'; SET LOCAL row_security=on; SET LOCAL bytea_output='hex'`); err != nil {
		return report, err
	}
	var snapshot time.Time
	if err = tx.QueryRow(ctx, `SELECT transaction_timestamp(), pg_current_snapshot()::text`).Scan(&snapshot, new(string)); err != nil {
		return report, err
	}
	report.SnapshotAt = &snapshot
	// Use the database clock for all successful scan observation times. Mixing
	// database snapshot time with the host clock can invert the interval when
	// their clocks differ, even though the snapshot was acquired after BEGIN.
	report.StartedAt = snapshot
	totals := Update{Lease: work.Lease, Status: "scanning"}
	for _, table := range work.Tables {
		result, scanErr := scanTable(ctx, tx, table, work, analyzer, func(rows, bytes int64) error {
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
	if err = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&report.CompletedAt); err != nil {
		return report, err
	}
	return report, tx.Commit(ctx)
}

func scanTable(ctx context.Context, tx pgx.Tx, table Table, work Work, a content.Analyzer, progress func(int64, int64) error) (TableResult, error) {
	result := TableResult{Schema: table.Schema, Name: table.Name, Outcome: "clean"}
	if work.ScanType == "corruption" {
		result.Outcome = "inconclusive"
		result.Detail = "The detector does not provide a corruption all-clear verdict."
	}
	// Check identity again inside the snapshot. A dropped/recreated table is not its old OID.
	var oid string
	var rls bool
	err := tx.QueryRow(ctx, `SELECT c.oid::text,c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relname=$2 AND c.relkind='r'`, table.Schema, table.Name).Scan(&oid, &rls)
	if err != nil || oid != table.ID {
		return result, errors.New("table changed since discovery; discover tables again")
	}
	if rls {
		return result, errors.New("row-level security is enabled; full table visibility cannot be certified")
	}
	columns, err := tx.Query(ctx, `SELECT attname, atttypid=17 FROM pg_attribute WHERE attrelid=$1::oid AND attnum>0 AND NOT attisdropped ORDER BY attnum`, oid)
	if err != nil {
		return result, err
	}
	names := []string{}
	binaryColumns := []bool{}
	for columns.Next() {
		var name string
		var binaryValue bool
		if err = columns.Scan(&name, &binaryValue); err != nil {
			columns.Close()
			return result, err
		}
		names = append(names, name)
		binaryColumns = append(binaryColumns, binaryValue)
	}
	err = columns.Err()
	columns.Close()
	if err != nil {
		return result, err
	}
	if len(names) == 0 || len(names) > maxColumns {
		return result, errors.New("table column count is outside bounded scan limits")
	}
	fields := []string{}
	for _, name := range names {
		q := pgx.Identifier{name}.Sanitize()
		fields = append(fields, fmt.Sprintf("CASE WHEN octet_length(%s::text)<=%d THEN %s::text ELSE NULL END, coalesce(octet_length(%s::text)>%d,false)", q, maxCell, q, q, maxCell))
	}
	relation := pgx.Identifier{table.Schema, table.Name}.Sanitize()
	if _, err = tx.Exec(ctx, "DECLARE ed_scan_cursor NO SCROLL CURSOR FOR SELECT "+strings.Join(fields, ",")+" FROM ONLY "+relation); err != nil {
		return result, err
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
		rows, e := tx.Query(ctx, fmt.Sprintf("FETCH FORWARD %d FROM ed_scan_cursor", work.BatchRows), pgx.QueryExecModeExec)
		if e != nil {
			return result, e
		}
		batchRows, batchBytes := int64(0), int64(0)
		for rows.Next() {
			values, e := rows.Values()
			if e != nil {
				rows.Close()
				return result, e
			}
			batchRows++
			for i, name := range names {
				if values[i*2+1] == true {
					result.incomplete = true
					result.Outcome = merge(result.Outcome, "inconclusive")
					if result.Outcome != "detected" {
						result.Detail = "Oversized values were excluded to bound resource use."
					}
				}
				if values[i*2] == nil {
					continue
				}
				v := values[i*2].(string)
				// Size the same decoded bytes the encryption analyzer will test.
				bytes := content.ValueBytes(v)
				if bytes == 0 {
					continue
				}
				if work.ScanType == "corruption" {
					answer, analyzeErr := analyzeCorruption(ctx, a, v, binaryColumns[i])
					if analyzeErr != nil {
						rows.Close()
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
						rows.Close()
						return result, e
					}
				}
			}
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return result, e
		}
		result.RowsScanned += batchRows
		result.BytesScanned += batchBytes
		// FETCH results are closed before ED or HTTP work, keeping pgx's protocol usable.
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
		pause := time.Duration(work.PauseMS) * time.Millisecond
		// Slow batches get an equal pause, lowering duty cycle under pressure.
		if elapsed := time.Since(batchStart); work.PauseMS > 0 && elapsed > pause {
			pause = elapsed
		}
		if pause > 5*time.Second {
			pause = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(pause):
		}
	}
	for col := range buffers {
		if err = flush(col, true); err != nil {
			return result, err
		}
	}
	_, err = tx.Exec(ctx, "CLOSE ed_scan_cursor")
	return result, err
}
func merge(current, next string) string {
	if current == "detected" || (current == "inconclusive" && next == "clean") {
		return current
	}
	return next
}
