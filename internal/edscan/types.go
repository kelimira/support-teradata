// Package edscan reads database content on demand and reuses the stream's ED analyser.
package edscan

import "time"

type Table struct {
	ID       string `json:"id"`
	Schema   string `json:"schema"`
	Name     string `json:"name"`
	Rows     *int64 `json:"rows"`
	Bytes    int64  `json:"bytes"`
	Readable bool   `json:"readable"`
}
type Scope struct {
	Kind     string   `json:"kind"`
	TableIDs []string `json:"table_ids"`
}
type Work struct {
	ScanType   string  `json:"scan_type"`
	ID         string  `json:"id"`
	Kind       string  `json:"kind"`
	Tables     []Table `json:"tables"`
	BatchRows  int     `json:"batch_rows"`
	PauseMS    int     `json:"pause_ms"`
	MaxSeconds int     `json:"max_seconds"`
	Lease      string  `json:"lease"`
}
type TableResult struct {
	incomplete   bool
	Schema       string `json:"schema"`
	Name         string `json:"name"`
	RowsScanned  int64  `json:"rows_scanned"`
	BytesScanned int64  `json:"bytes_scanned"`
	Outcome      string `json:"outcome"`
	Detail       string `json:"detail"`
}
type Report struct {
	ScanType        string        `json:"scan_type"`
	Outcome         string        `json:"outcome"`
	Coverage        string        `json:"coverage"`
	Consistency     string        `json:"consistency"`
	SnapshotAt      *time.Time    `json:"snapshot_at"`
	StartedAt       time.Time     `json:"started_at"`
	CompletedAt     time.Time     `json:"completed_at"`
	DetectorVersion string        `json:"detector_version"`
	Tables          []TableResult `json:"tables"`
}
type Update struct {
	Lease           string  `json:"lease"`
	Status          string  `json:"status"`
	Tables          []Table `json:"tables,omitempty"`
	Report          *Report `json:"report"`
	TablesCompleted int     `json:"tables_completed"`
	RowsScanned     int64   `json:"rows_scanned"`
	BytesScanned    int64   `json:"bytes_scanned"`
	Error           string  `json:"error"`
}
