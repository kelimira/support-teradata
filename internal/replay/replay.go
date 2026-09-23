// Package replay runs recorded evidence through the pipeline and reports what
// happened, deterministically.
//
// The fitness function for the whole system is that identical evidence plus an
// identical ruleset produces an identical result. This package is where that
// stops being a claim: a Result contains no wall-clock value of any kind, so
// two runs over the same input are comparable byte for byte rather than
// approximately.
//
// Run metadata — how long it took, when it happened — is genuinely useful and
// is deliberately kept outside the Result. If a number cannot be reproduced by
// re-running, it does not belong in the artifact we compare.
package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/ledger"
	"github.com/elastio/database-monitoring-agent/internal/source"
)

// Result is deterministic and comparable.
type Result struct {
	SourceID   string      `json:"source_id"`
	Envelopes  int         `json:"envelopes"`
	Accepted   int         `json:"accepted"`
	Duplicates int         `json:"duplicates"`
	Rejected   []Rejection `json:"rejected"`
	Lineages   []Lineage   `json:"lineages"`
}

// Rejection records evidence the ledger refused, and why.
//
// A rejection is reported rather than fatal. A corpus with one malformed
// fixture should say which one and keep going; aborting the run turns a
// one-line fix into a bisect.
type Rejection struct {
	// Index is the position in the source stream. It is reported alongside the
	// logical id because an envelope invalid enough to be rejected may have an
	// identity that is itself unusable.
	Index     int    `json:"index"`
	LogicalID string `json:"logical_id"`
	Reason    string `json:"reason"`
}

// Lineage is what was accepted for one linear history.
type Lineage struct {
	SourceID        string            `json:"source_id"`
	Lineage         string            `json:"lineage"`
	Accepted        int               `json:"accepted"`
	HighestAccepted evidence.Position `json:"highest_accepted"`

	// LogicalIDs are in commit order, which is the order the ledger returns
	// them in — never arrival order.
	LogicalIDs []string `json:"logical_ids"`
}

// streamKey identifies one lineage within one source.
type streamKey struct {
	sourceID string
	lineage  string
}

// Run replays a source into a ledger and reports what happened.
//
// It returns an error only when the run itself could not proceed. Evidence the
// ledger refused appears in Result.Rejected.
func Run(ctx context.Context, src source.Source, led ledger.Ledger) (Result, error) {
	result := Result{
		SourceID: src.ID(),
		Rejected: []Rejection{},
		Lineages: []Lineage{},
	}

	seen := map[streamKey]struct{}{}

	envelopes, errs := src.Envelopes(ctx)
	for e := range envelopes {
		index := result.Envelopes
		result.Envelopes++

		// Track the lineage even when the envelope is rejected, so a lineage
		// that produced nothing but rejections is still visible in the result
		// rather than silently absent.
		seen[streamKey{sourceID: e.SourceID, lineage: e.Lineage}] = struct{}{}

		isNew, err := led.Accept(ctx, e)
		switch {
		case err != nil:
			result.Rejected = append(result.Rejected, Rejection{
				Index:     index,
				LogicalID: e.LogicalID(),
				Reason:    err.Error(),
			})
		case isNew:
			result.Accepted++
		default:
			result.Duplicates++
		}
	}

	if err := <-errs; err != nil {
		return result, fmt.Errorf("replay %s: %w", src.ID(), err)
	}

	// A source is allowed to stop on cancellation and close its channels
	// without an error, so a closed stream alone cannot distinguish "ended"
	// from "truncated". Without this, cancelling mid-replay produced a Result
	// that looked complete with almost every transaction missing.
	if err := ctx.Err(); err != nil {
		return result, fmt.Errorf("replay %s stopped after %d envelopes: %w", src.ID(), result.Envelopes, err)
	}

	keys := make([]streamKey, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	// Sorted so the result does not depend on map iteration order. Determinism
	// has to survive the reporting layer too, or the comparison is worthless.
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].sourceID != keys[j].sourceID {
			return keys[i].sourceID < keys[j].sourceID
		}
		return keys[i].lineage < keys[j].lineage
	})

	for _, k := range keys {
		accepted, err := led.Since(ctx, k.sourceID, k.lineage, evidence.Position{}, 0)
		if err != nil {
			return result, fmt.Errorf("replay %s: reading lineage %s: %w", src.ID(), k.lineage, err)
		}
		ids := make([]string, 0, len(accepted))
		for _, e := range accepted {
			ids = append(ids, e.LogicalID())
		}

		highest, found, err := led.Accepted(ctx, k.sourceID, k.lineage)
		if err != nil {
			return result, fmt.Errorf("replay %s: reading accepted position: %w", src.ID(), err)
		}
		if !found {
			// A lineage whose every envelope was rejected. The ledger contract
			// requires the zero position here (see the conformance suite), and
			// restating it makes the intent explicit: reporting zero is not an
			// acknowledgement, it is the absence of one.
			highest = evidence.Position{}
		}

		result.Lineages = append(result.Lineages, Lineage{
			SourceID:        k.sourceID,
			Lineage:         k.lineage,
			Accepted:        len(accepted),
			HighestAccepted: highest,
			LogicalIDs:      ids,
		})
	}

	// Cross-check the two independent views of the same run: what Accept
	// reported, and what the ledger hands back. They are computed separately
	// and should agree exactly. A ledger that quietly evicts, or a read path
	// that returns a subset, shows up here and nowhere else — the counts would
	// otherwise disagree in the artifact with nothing to notice it.
	stored := 0
	for _, l := range result.Lineages {
		stored += len(l.LogicalIDs)
	}
	if stored != result.Accepted {
		return result, fmt.Errorf(
			"replay %s: accepted %d transactions but the ledger returned %d; evidence was lost between acceptance and retrieval",
			src.ID(), result.Accepted, stored)
	}

	return result, nil
}

// Marshal renders a result in canonical form, with the same guarantees the
// evidence wire format has: no HTML escaping, sorted map keys, stable order.
func Marshal(r Result) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return nil, fmt.Errorf("marshal result: %w", err)
	}
	return buf.Bytes(), nil
}
