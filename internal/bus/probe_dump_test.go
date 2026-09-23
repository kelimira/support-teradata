package bus_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/bus"
)

// TestDumpBusEventsForProbe writes real encoded events where
// scripts/probe-dbwatch-bus.sh can feed them to the platform's own model.
//
// It exists because checking that the platform ignores unknown fields turned
// out to say nothing about whether it can parse an actual event: it could not,
// 35953 times out of 35953. A premise is not a conclusion.
//
// A test rather than a helper binary because it needs the corpus reader, and
// skipped unless asked so an ordinary run pays nothing for it.
func TestDumpBusEventsForProbe(t *testing.T) {
	out := os.Getenv("QUELL_BUS_EVENT_DUMP")
	if out == "" {
		t.Skip("QUELL_BUS_EVENT_DUMP is not set; this exists for scripts/probe-dbwatch-bus.sh")
	}

	f, err := os.Create(out)
	if err != nil {
		t.Fatalf("create %s: %v", out, err)
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	n := 0
	for _, env := range corpusEnvelopes(t) {
		for _, ev := range bus.Encode(env) {
			if err := enc.Encode(ev); err != nil {
				t.Fatalf("encode: %v", err)
			}
			n++
		}
	}
	if n == 0 {
		t.Fatal("wrote no events, so anything measured from this file would be vacuous")
	}
	t.Logf("wrote %d events to %s", n, out)
}
