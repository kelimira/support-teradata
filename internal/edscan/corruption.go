package edscan

import (
	"context"
	"github.com/elastio/database-monitoring-agent/internal/content"
)

func analyzeCorruption(ctx context.Context, a content.Analyzer, value string, binaryValue bool) (string, error) {
	return a.AnalyzeCorruptionValue(ctx, value, binaryValue)
}
