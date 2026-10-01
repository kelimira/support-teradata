// Command quell-ask-ed asks Elastio's encryption detector (ED) about what
// quell-classify gathered, and writes the verdicts for `quell -encryption`.
//
//	quell-classify -out "$DIR" < window.ndjson
//	quell-ask-ed -ed 127.0.0.1:50051 "$DIR/manifest.json" > verdicts.json
//	quell -encryption verdicts.json < window.ndjson
//
// It calls ED over its gRPC contract, against ED's own server built from the
// commit pinned at third_party/ed; scripts/ed-server.sh runs it. ED reads each file from its OWN
// filesystem, so the directory quell-classify wrote must be visible to the
// server at the same path -- ed-server.sh mounts it that way.
//
// THE NETWORK STOPS HERE. What ED answers is written to a file, and quell
// reads the file: the decision path holds no connection, so the same evidence
// still produces the same finding months later, whatever ED would say today.
//
// A verdict is written for every file ED judged, whatever it said. What this
// refuses to write is a verdict file with holes: if ED cannot be reached, or
// cannot see a file, it exits non-zero and writes nothing, so a caller skips
// the step rather than reading an incomplete answer as a complete one.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/ed"
)

// Verdict is one column's answer, in the shape `quell -encryption` reads.
type Verdict struct {
	Relation          string  `json:"relation"`
	Column            string  `json:"column"`
	Rows              int     `json:"rows"`
	Sampled           bool    `json:"sampled"`
	Classification    string  `json:"classification"`
	NormalisedEntropy float64 `json:"normalised_entropy"`
	// Error is ED's own message when it could not judge the file.
	Error string `json:"error,omitempty"`
}

// blob is the part of quell-classify's manifest this reads.
type blob struct {
	Relation string `json:"relation"`
	Column   string `json:"column"`
	Rows     int    `json:"rows"`
	Sampled  bool   `json:"sampled"`
	File     string `json:"file"`
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("quell-ask-ed", flag.ContinueOnError)
	fs.SetOutput(stderr)
	defAddr := os.Getenv("QUELL_ED_ADDR")
	if defAddr == "" {
		defAddr = "127.0.0.1:50051"
	}
	addr := fs.String("ed", defAddr, "the encryption detector's gRPC address, host:port (default from QUELL_ED_ADDR)")
	floor := fs.Int("min-bytes", 2048,
		"the smallest file ED is asked to judge (its cs_threshold). ED's own default is 8 KB; 2 KB is the measured floor at which encrypted and ordinary content still separate, and quell-classify sends nothing smaller")
	timeout := fs.Duration("timeout", 60*time.Second, "how long ED may take over one file")
	health := fs.Bool("health", false, "check the detector's worker health without reading a manifest")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: quell-ask-ed [flags] manifest.json > verdicts.json")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *health {
		if fs.NArg() != 0 {
			fs.Usage()
			return 2
		}
		client, err := ed.New(*addr)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		if err = client.HealthCheck(ctx); err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return 2
	}
	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "quell-ask-ed: "+format+"\n", a...)
		return 1
	}

	raw, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		return fail("reading the manifest: %v", err)
	}
	var blobs []blob
	if err := json.Unmarshal(raw, &blobs); err != nil {
		return fail("manifest %s: %v", fs.Arg(0), err)
	}

	c, err := ed.New(*addr)
	if err != nil {
		return fail("%v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	err = c.HealthCheck(ctx)
	cancel()
	if err != nil {
		return fail("no encryption detector answering at %s: %v\n"+
			"              start one with scripts/ed-server.sh, or point -ed at one", *addr, err)
	}

	verdicts := []Verdict{}
	for _, b := range blobs {
		if b.Relation == "" || b.Column == "" || b.File == "" {
			return fail("manifest %s: an entry names no relation, column or file", fs.Arg(0))
		}
		path, err := filepath.Abs(b.File)
		if err != nil {
			return fail("%v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		r, err := c.AnalyzeFile(ctx, path, ed.Parameters{CSThreshold: int32(*floor)})
		cancel()
		if err != nil {
			return fail("%s.%s: %v", b.Relation, b.Column, err)
		}
		if r.Classification == ed.FileNotFound {
			return fail("%s.%s: the encryption detector cannot see %s (%s)\n"+
				"              ED reads files from its own filesystem; mount this directory into it at the same path",
				b.Relation, b.Column, path, r.ErrorMessage)
		}
		v := Verdict{
			Relation: b.Relation, Column: b.Column, Rows: b.Rows, Sampled: b.Sampled,
			Classification: string(r.Classification), NormalisedEntropy: round2(r.NormalisedEntropy()),
		}
		if r.Classification == ed.Error || r.Classification == ed.Unspecified {
			v.Error = r.ErrorMessage
			fmt.Fprintf(stderr, "quell-ask-ed: %s.%s: ED could not judge it: %s %s\n",
				b.Relation, b.Column, r.Classification, r.ErrorMessage)
		}
		verdicts = append(verdicts, v)
	}

	out, err := json.MarshalIndent(verdicts, "", "  ")
	if err != nil {
		return fail("%v", err)
	}
	stdout.Write(append(out, '\n'))
	return 0
}

func round2(f float64) float64 {
	return float64(int64(f*100+0.5)) / 100
}
