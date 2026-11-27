package teradata

import "strings"

type kind int

const (
	skip kind = iota
	text
	binary
	unguardable // JSON and XML: no length function applies, so no cell cap can be enforced
)

// classify maps DBC.ColumnsV.ColumnType. Numbers, dates, intervals, periods and
// UDTs cannot hold ciphertext or a damaged document and are skipped.
func classify(columnType string) kind {
	switch strings.TrimSpace(strings.ToUpper(columnType)) {
	case "CF", "CV", "CO":
		return text
	case "BF", "BV", "BO":
		return binary
	case "JN", "XM":
		return unguardable
	}
	return skip
}
