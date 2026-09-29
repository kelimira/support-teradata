// Command quell-classify prepares the values a window rewrote for content
// analysis, and writes them where an analyser can read them.
//
// IT DOES NOT CLASSIFY. It gathers, and something else -- Elastio's encryption
// detector (ED) -- answers. The split is deliberate and is the same one
// cmd/quell-sizes had for table sizes before it: the decision path holds no
// network connection, so the same evidence always produces the same finding,
// and a finding stays defensible months later. An analyser's verdict is
// recorded as evidence, exactly like a table size, rather than re-derived at
// verdict time from a service that may answer differently or not be running.
//
// ED's own interface is a FILE PATH, so files are what this writes, and
// nothing here speaks to ED. cmd/quell-ask-ed asks it about the manifest, over
// ED's gRPC contract, and writes the verdicts quell reads.
//
// Two gates decide what is worth asking about, cheapest first:
//
//  1. SHAPE. The relation had rows rewritten in place in this window. A window
//     that rewrote nothing has nothing to classify, and a deletion leaves no
//     new value to look at.
//
//  2. SIZE. One column accumulated at least -min-bytes of new values. This is
//     not a policy number: measured against ED, below about 2 KB it answers
//     "not enough data" whatever it is given, so a smaller blob buys a round
//     trip and a customer's data leaving for an answer that cannot arrive.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"github.com/elastio/database-monitoring-agent/internal/content"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
)

func main() {
	out := flag.String("out", "", "directory to write the gathered values and manifest.json into")
	minBytes := flag.Int("min-bytes", 2048,
		"skip a column that accumulated less than this. Below roughly 2 KB an analyser cannot reach a verdict, so a smaller blob sends a customer's data for an answer that cannot arrive")
	maxBytes := flag.Int("max-bytes", 65536,
		"send at most this much per column, sampled across the window. An analyser reads a bounded prefix, so beyond this the bytes are carried and discarded")
	maxTxBytes := flag.Int("max-transaction-bytes", evidence.DefaultMaxLineBytes,
		"largest single captured transaction that will be read")
	flag.Parse()

	if *out == "" {
		fail("-out is required; this command writes files for an analyser to read")
	}
	if *minBytes < 1 || *maxBytes < *minBytes {
		fail("-min-bytes must be positive and -max-bytes at least as large; got %d and %d", *minBytes, *maxBytes)
	}

	envelopes, err := evidence.ReadNDJSON(os.Stdin, evidence.WithMaxLineBytes(*maxTxBytes))
	if err != nil {
		fail("reading evidence: %v", err)
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fail("%v", err)
	}

	blobs := content.Gather(envelopes, *minBytes, *maxBytes)
	for i := range blobs {
		name := blobs[i].Relation + "." + blobs[i].Column + ".bin"
		path := filepath.Join(*out, name)
		if err := os.WriteFile(path, blobs[i].Data(), 0o644); err != nil {
			fail("%v", err)
		}
		blobs[i].File = path
	}
	manifest := filepath.Join(*out, "manifest.json")
	b, err := json.MarshalIndent(blobs, "", "  ")
	if err != nil {
		fail("%v", err)
	}
	if err := os.WriteFile(manifest, append(b, '\n'), 0o644); err != nil {
		fail("%v", err)
	}
	fmt.Fprintf(os.Stderr, "%d column(s) gathered for analysis; manifest at %s\n", len(blobs), manifest)
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "quell-classify: "+format+"\n", args...)
	os.Exit(1)
}
