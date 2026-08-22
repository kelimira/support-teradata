package main_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Live tests, because a sampler that has never met a database is a formatter.
// CI asserts every TestLive* ran rather than skipped.

type result struct {
	stdout, stderr string
	exit           int
}

func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "quell-sizes")
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("building: %v\n%s", err, out)
	}
	return bin
}

func run(t *testing.T, bin string, args ...string) result {
	t.Helper()
	cmd := exec.Command(bin, args...)
	var o, e bytes.Buffer
	cmd.Stdout, cmd.Stderr = &o, &e
	err := cmd.Run()
	r := result{stdout: o.String(), stderr: e.String()}
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee):
		r.exit = ee.ExitCode()
	default:
		t.Fatalf("running: %v", err)
	}
	return r
}

func dsn(t *testing.T) string {
	t.Helper()
	d := os.Getenv("QUELL_PG_DSN")
	if d == "" {
		t.Skip("QUELL_PG_DSN is not set; a sampler needs a database")
	}
	return d
}

func connect(t *testing.T, d string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, d)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

func exec_(t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("exec %.60q: %v", sql, err)
	}
}

func sizes(t *testing.T, r result) map[string]int64 {
	t.Helper()
	if r.exit != 0 {
		t.Fatalf("exit %d\nstdout: %s\nstderr: %s", r.exit, r.stdout, r.stderr)
	}
	var m map[string]int64
	if err := json.Unmarshal([]byte(r.stdout), &m); err != nil {
		t.Fatalf("output is not the JSON cmd/quell reads: %v\n%s", err, r.stdout)
	}
	return m
}

// TestLiveSizesMatchExactCounts is the claim the sampler exists to make: that a
// denominator can be had without a full scan and still be right.
//
// ANALYZE first, because that is the lever. Measured across the demo schema,
// reltuples matched an exact count on nine of nine tables once analyzed -- and
// it is the estimator that read 1000 where n_live_tup read 2000 on the same
// table (issue #103).
func TestLiveSizesMatchExactCounts(t *testing.T) {
	d := dsn(t)
	conn := connect(t, d)
	bin := build(t)

	exec_(t, conn, `DROP SCHEMA IF EXISTS qsz CASCADE; CREATE SCHEMA qsz`)
	t.Cleanup(func() { exec_(t, conn, `DROP SCHEMA IF EXISTS qsz CASCADE`) })

	want := map[string]int64{"qsz.small": 17, "qsz.medium": 2500, "qsz.empty": 0}
	for name, n := range want {
		table := strings.TrimPrefix(name, "qsz.")
		exec_(t, conn, `CREATE TABLE qsz.`+table+`(id int primary key, pad text)`)
		if n > 0 {
			exec_(t, conn, `INSERT INTO qsz.`+table+
				` SELECT g, repeat('x', 40) FROM generate_series(1, `+itoa(n)+`) g`)
		}
	}

	got := sizes(t, run(t, bin, "-dsn", d, "-schemas", "qsz", "-analyze"))

	for name, n := range want {
		if got[name] != n {
			t.Errorf("%s sampled as %d, exact count is %d", name, got[name], n)
		}
	}
	if len(got) != len(want) {
		t.Errorf("sampled %d tables, want %d: %v", len(got), len(want), got)
	}
}

// TestLiveNeverAnalysedIsSkippedNotGuessed. reltuples is -1 for a table that has
// no statistics, which means "unknown" and not "empty". Emitting it would put a
// NEGATIVE denominator into the pipeline; emitting 0 would claim an empty table
// and make every deletion 100% of it. Neither is acceptable, so the table is
// left out and said out loud.
func TestLiveNeverAnalysedIsSkippedNotGuessed(t *testing.T) {
	d := dsn(t)
	conn := connect(t, d)
	bin := build(t)

	exec_(t, conn, `DROP SCHEMA IF EXISTS qsz2 CASCADE; CREATE SCHEMA qsz2`)
	t.Cleanup(func() { exec_(t, conn, `DROP SCHEMA IF EXISTS qsz2 CASCADE`) })
	exec_(t, conn, `CREATE TABLE qsz2.fresh(id int primary key)`)
	exec_(t, conn, `INSERT INTO qsz2.fresh SELECT generate_series(1, 40)`)
	exec_(t, conn, `CREATE TABLE qsz2.never_analysed(id int primary key)`)
	exec_(t, conn, `INSERT INTO qsz2.never_analysed SELECT generate_series(1, 900)`)
	exec_(t, conn, `ANALYZE qsz2.fresh`)

	r := run(t, bin, "-dsn", d, "-schemas", "qsz2")
	got := sizes(t, r)

	if _, present := got["qsz2.never_analysed"]; present {
		t.Errorf("a table with no statistics was given a denominator anyway: %v", got)
	}
	for _, v := range got {
		if v < 0 {
			t.Errorf("a negative denominator reached the output: %v", got)
		}
	}
	if !strings.Contains(r.stderr, "never_analysed") {
		t.Errorf("the skipped table was not reported; a silently missing denominator "+
			"is how a table stops being watched without anybody noticing.\nstderr: %s", r.stderr)
	}
	if !strings.Contains(r.stderr, "ESTIMATES") {
		t.Errorf("the output does not say it is an estimate:\n%s", r.stderr)
	}
}

// TestLiveEmptySchemaRefusesRatherThanEmitNothing. A sizes file with nothing in
// it looks like a denominator and is not one -- cmd/quell refuses to read one,
// so this refuses to write one.
func TestLiveEmptySchemaRefusesRatherThanEmitNothing(t *testing.T) {
	d := dsn(t)
	conn := connect(t, d)
	bin := build(t)

	exec_(t, conn, `DROP SCHEMA IF EXISTS qsz3 CASCADE; CREATE SCHEMA qsz3`)
	t.Cleanup(func() { exec_(t, conn, `DROP SCHEMA IF EXISTS qsz3 CASCADE`) })

	r := run(t, bin, "-dsn", d, "-schemas", "qsz3")
	if r.exit == 0 {
		t.Fatalf("a schema with no tables produced a sizes file: %q", r.stdout)
	}
	if !strings.Contains(r.stderr, "looks like a denominator") {
		t.Errorf("unhelpful refusal: %s", r.stderr)
	}
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
