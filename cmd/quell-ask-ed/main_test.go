package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeED answers HealthCheck by echoing, and AnalyzeFile with the
// classification number answers holds for the requested path.
func fakeED(t *testing.T, answers map[string]uint64) (addr string, asked *[]string) {
	t.Helper()
	var paths []string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := body[5:]
		var reply []byte
		switch {
		case strings.HasSuffix(r.URL.Path, "/HealthCheck"):
			reply = req
		case strings.HasSuffix(r.URL.Path, "/AnalyzeFile"):
			// field 1, a length-delimited path, is first.
			l, n := binary.Uvarint(req[1:])
			path := string(req[1+n : 1+n+int(l)])
			paths = append(paths, path)
			class, ok := answers[filepath.Base(path)]
			if !ok {
				class = 6 // FILE_NOT_FOUND
			}
			reply = binary.AppendUvarint(reply, 1<<3)
			reply = binary.AppendUvarint(reply, class)
			rep := []byte(`{"snorm": 99.968}`)
			reply = append(reply, 2<<3|2, byte(len(rep)))
			reply = append(reply, rep...)
			if class == 5 || class == 6 {
				msg := []byte("it went wrong")
				reply = append(reply, 3<<3|2, byte(len(msg)))
				reply = append(reply, msg...)
			}
		}
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status")
		frame := make([]byte, 5)
		binary.BigEndian.PutUint32(frame[1:], uint32(len(reply)))
		w.Write(append(frame, reply...))
		w.Header().Set("Grpc-Status", "0")
	}))
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &p
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), &paths
}

func manifest(t *testing.T, entries ...blob) string {
	t.Helper()
	dir := t.TempDir()
	for i := range entries {
		if entries[i].File != "" && !filepath.IsAbs(entries[i].File) {
			continue
		}
		entries[i].File = filepath.Join(dir, entries[i].File)
	}
	b, _ := json.Marshal(entries)
	path := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func ask(args ...string) (code int, stdout, stderr string) {
	var o, e bytes.Buffer
	code = run(args, &o, &e)
	return code, o.String(), e.String()
}

// Every column ED judged gets a verdict, in the shape quell -encryption reads.
func TestEveryJudgedColumnGetsAVerdict(t *testing.T) {
	addr, _ := fakeED(t, map[string]uint64{"a.bin": 1, "b.bin": 2, "c.bin": 4})
	m := manifest(t,
		blob{Relation: "qw.invoices", Column: "memo", Rows: 4000, Sampled: true, File: "a.bin"},
		blob{Relation: "qw.invoices", Column: "note", Rows: 12, File: "b.bin"},
		blob{Relation: "qw.orders", Column: "ref", Rows: 3, File: "c.bin"},
	)
	code, out, errs := ask("-ed", addr, m)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errs)
	}
	var got []map[string]any
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	want := []string{"ENCRYPTED", "NOT_ENCRYPTED", "INCONCLUSIVE"}
	if len(got) != len(want) {
		t.Fatalf("%d verdicts for 3 columns: %s", len(got), out)
	}
	for i, w := range want {
		if got[i]["classification"] != w {
			t.Errorf("verdict %d: %v, want %s", i, got[i]["classification"], w)
		}
	}
	first := got[0]
	if first["relation"] != "qw.invoices" || first["column"] != "memo" ||
		first["rows"] != 4000.0 || first["sampled"] != true || first["normalised_entropy"] != 99.97 {
		t.Errorf("the verdict did not carry the manifest through: %v", first)
	}
	if _, ok := first["error"]; ok {
		t.Errorf("a judged verdict carries an error field: %v", first)
	}
}

// ED reads its own filesystem, so a relative manifest path is sent absolute.
func TestRelativePathsAreSentAbsolute(t *testing.T) {
	addr, asked := fakeED(t, map[string]uint64{"rel.bin": 2})
	dir := t.TempDir()
	t.Chdir(dir)
	m := manifest(t, blob{Relation: "r.t", Column: "c", File: "rel.bin"})
	// manifest() only roots absolute entries; rewrite this one relative.
	b, _ := json.Marshal([]blob{{Relation: "r.t", Column: "c", File: "rel.bin"}})
	os.WriteFile(m, b, 0o644)
	if code, _, errs := ask("-ed", addr, m); code != 0 {
		t.Fatalf("exit %d: %s", code, errs)
	}
	if want := filepath.Join(dir, "rel.bin"); len(*asked) != 1 || !samePath((*asked)[0], want) {
		t.Errorf("asked about %v, want %s", *asked, want)
	}
}

func samePath(a, b string) bool {
	ra, _ := filepath.EvalSymlinks(filepath.Dir(a))
	rb, _ := filepath.EvalSymlinks(filepath.Dir(b))
	return filepath.IsAbs(a) && ra == rb && filepath.Base(a) == filepath.Base(b)
}

// A file ED cannot see means the directory was not shared with it. That is a
// deployment fault, not a verdict, and no verdict file is written.
func TestAFileTheDetectorCannotSeeWritesNothing(t *testing.T) {
	addr, _ := fakeED(t, map[string]uint64{"a.bin": 1})
	m := manifest(t,
		blob{Relation: "r.t", Column: "a", File: "a.bin"},
		blob{Relation: "r.t", Column: "b", File: "missing.bin"},
	)
	code, out, errs := ask("-ed", addr, m)
	if code != 1 || out != "" {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	if !strings.Contains(errs, "same path") {
		t.Errorf("the refusal does not say how to fix it: %s", errs)
	}
}

// ED unable to judge a file is recorded -- with its reason, and said aloud --
// rather than dropped.
func TestAnAnalysisErrorIsRecordedAndSaid(t *testing.T) {
	addr, _ := fakeED(t, map[string]uint64{"a.bin": 5, "b.bin": 1})
	m := manifest(t,
		blob{Relation: "r.t", Column: "a", File: "a.bin"},
		blob{Relation: "r.t", Column: "b", File: "b.bin"},
	)
	code, out, errs := ask("-ed", addr, m)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errs)
	}
	var got []Verdict
	json.Unmarshal([]byte(out), &got)
	if len(got) != 2 || got[0].Classification != "ERROR" || got[0].Error != "it went wrong" || got[1].Classification != "ENCRYPTED" {
		t.Errorf("verdicts %+v", got)
	}
	if !strings.Contains(errs, "r.t.a") {
		t.Errorf("the error was not said: %q", errs)
	}
}

// No detector means no verdict file, and a message saying how to get one.
func TestNoDetectorWritesNothing(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	m := manifest(t, blob{Relation: "r.t", Column: "a", File: "a.bin"})
	code, out, errs := ask("-ed", addr, m)
	if code != 1 || out != "" {
		t.Fatalf("exit %d, stdout %q", code, out)
	}
	if !strings.Contains(errs, "scripts/ed-server.sh") {
		t.Errorf("the refusal does not say how to start one: %s", errs)
	}
}

// Nothing gathered is an empty verdict list, which quell reads as no verdicts.
func TestAnEmptyManifestIsAnEmptyList(t *testing.T) {
	addr, asked := fakeED(t, nil)
	code, out, errs := ask("-ed", addr, manifest(t))
	if code != 0 || strings.TrimSpace(out) != "[]" || len(*asked) != 0 {
		t.Fatalf("exit %d, stdout %q, asked %v: %s", code, out, *asked, errs)
	}
}

func TestBadInvocations(t *testing.T) {
	addr, _ := fakeED(t, nil)
	dir := t.TempDir()
	notJSON := filepath.Join(dir, "m.json")
	os.WriteFile(notJSON, []byte("{"), 0o644)
	noFile := filepath.Join(dir, "n.json")
	os.WriteFile(noFile, []byte(`[{"relation":"r.t","column":"c"}]`), 0o644)
	for name, c := range map[string]struct {
		args []string
		code int
	}{
		"no manifest":    {[]string{"-ed", addr}, 2},
		"two manifests":  {[]string{"-ed", addr, "a", "b"}, 2},
		"unknown flag":   {[]string{"-nope", "m"}, 2},
		"missing":        {[]string{"-ed", addr, filepath.Join(dir, "absent.json")}, 1},
		"not JSON":       {[]string{"-ed", addr, notJSON}, 1},
		"entry, no file": {[]string{"-ed", addr, noFile}, 1},
		"bad address":    {[]string{"-ed", "https://x:1", noFile}, 1},
	} {
		if code, out, _ := ask(c.args...); code != c.code || out != "" {
			t.Errorf("%s: exit %d (want %d), stdout %q", name, code, c.code, out)
		}
	}
}
