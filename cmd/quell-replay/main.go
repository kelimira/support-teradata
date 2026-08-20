// Command quell-replay replays recorded evidence and prints what happened.
//
// The output is deterministic: replaying the same input twice produces
// byte-identical JSON, which is what makes it usable as a regression artifact
// rather than only as something to read.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/kelimira/quell/internal/evidence"
	"github.com/kelimira/quell/internal/ledger"
	"github.com/kelimira/quell/internal/replay"
	"github.com/kelimira/quell/internal/source/fixture"
)

func main() {
	maxLine := flag.Int("max-line-bytes", evidence.DefaultMaxLineBytes,
		"largest transaction to read; this bounds memory, since an envelope is held whole")
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "usage: quell-replay [flags] <fixture-file-or-directory>\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()

	if flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}

	if err := run(flag.Arg(0), *maxLine); err != nil {
		fmt.Fprintf(os.Stderr, "quell-replay: %v\n", err)
		os.Exit(1)
	}
}

func run(path string, maxLine int) error {
	files, err := fixtureFiles(path)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		// A run over nothing is not a clean run. Reporting success here would
		// be the same vacuous pass the CI guard exists to prevent.
		return fmt.Errorf("no .ndjson fixtures found under %s", path)
	}

	var envelopes []evidence.Envelope
	for _, f := range files {
		handle, err := os.Open(f)
		if err != nil {
			return err
		}
		batch, err := evidence.ReadNDJSON(handle, evidence.WithMaxLineBytes(maxLine))
		handle.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		envelopes = append(envelopes, batch...)
	}

	src := fixture.New(filepath.Base(path), envelopes)
	defer src.Close()

	result, err := replay.Run(context.Background(), src, ledger.NewMemory())
	if err != nil {
		return err
	}

	out, err := replay.Marshal(result)
	if err != nil {
		return err
	}
	os.Stdout.Write(out)

	// Rejected evidence is reported in the result and also fails the command,
	// so a corpus run cannot go green with fixtures the ledger refused.
	if len(result.Rejected) > 0 {
		return fmt.Errorf("%d of %d envelopes were rejected", len(result.Rejected), result.Envelopes)
	}
	return nil
}

// fixtureFiles resolves a file or directory to a sorted list, so the command's
// output does not depend on the order the filesystem happens to return.
func fixtureFiles(path string) ([]string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []string{path}, nil
	}

	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".ndjson" {
			files = append(files, filepath.Join(path, e.Name()))
		}
	}
	sort.Strings(files)
	return files, nil
}
