package main_test

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

const capture = "0/1\t900\tBEGIN 900\n" +
	"0/2\t900\ttable public.orders: DELETE: id[bigint]:1\n" +
	"0/3\t900\ttable public.orders: DELETE: id[bigint]:2\n" +
	"0/4\t900\tCOMMIT 900 (at 2026-08-20 12:00:00.000000+00)\n"

// `-out -` must put EVIDENCE on stdout and the human report on stderr, or the two
// commands cannot be piped: a pipeline that ingests a table header as evidence
// fails in a way nobody reads the error for.
func TestOutDashSeparatesEvidenceFromReport(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "-source", "s", "-out", "-")
	cmd.Stdin = strings.NewReader(capture)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("run: %v\nstderr: %s", err, errb.String())
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("stdout has %d lines, expected one envelope", len(lines))
	}
	var env map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &env); err != nil {
		t.Errorf("stdout is not NDJSON: %v\n%s", err, lines[0])
	}
	if env["source_id"] != "s" {
		t.Errorf("stdout envelope has source_id %v", env["source_id"])
	}

	// The report must be on stderr, and no evidence may leak into it.
	if !strings.Contains(errb.String(), "captured 1 committed transaction") {
		t.Errorf("the report is not on stderr:\n%s", errb.String())
	}
	for _, line := range strings.Split(errb.String(), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "{") {
			t.Errorf("evidence leaked into stderr: %s", line)
		}
	}
}

// Without `-out -`, the report stays on stdout. Changing that would break every
// existing invocation, which is why it is pinned rather than assumed.
func TestWithoutOutDashTheReportStaysOnStdout(t *testing.T) {
	cmd := exec.Command("go", "run", ".", "-source", "s")
	cmd.Stdin = strings.NewReader(capture)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("run: %v\nstderr: %s", err, errb.String())
	}
	if !strings.Contains(out.String(), "captured 1 committed transaction") {
		t.Errorf("the report is not on stdout:\n%s", out.String())
	}
	if strings.Contains(out.String(), `"schema_version"`) {
		t.Errorf("evidence was written to stdout without -out -:\n%s", out.String())
	}
}
