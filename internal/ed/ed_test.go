package ed

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// fake is an EncryptionDetector served over unencrypted HTTP/2, answering each
// call with what reply returns. It records the last request it decoded.
type fake struct {
	method   string
	header   http.Header
	request  []byte
	protocol string
	reply    func(method string, req []byte, w http.ResponseWriter)
}

func (f *fake) start(t *testing.T) *Client {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.method = strings.TrimPrefix(r.URL.Path, service)
		f.header = r.Header.Clone()
		f.protocol = r.Proto
		body, _ := io.ReadAll(r.Body)
		if len(body) >= 5 {
			f.request = body[5:]
		}
		f.reply(f.method, f.request, w)
	}))
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	srv.Config.Protocols = &p
	srv.Start()
	t.Cleanup(srv.Close)
	c, err := New(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

// ok writes one message and an OK status, as a gRPC server does.
func ok(w http.ResponseWriter, msg []byte) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
	frame := make([]byte, 5)
	binary.BigEndian.PutUint32(frame[1:], uint32(len(msg)))
	w.Write(append(frame, msg...))
	w.Header().Set("Grpc-Status", "0")
}

func analyzeReply(class uint64, report, errMsg string) []byte {
	var b []byte
	b = appendVarintField(b, 1, class)
	if report != "" {
		b = appendBytesField(b, 2, []byte(report))
	}
	if errMsg != "" {
		b = appendBytesField(b, 3, []byte(errMsg))
	}
	return b
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return c
}

// The request carries the path and the size floor where the proto puts them,
// travels as gRPC over HTTP/2, and passes the caller's deadline on.
func TestTheRequestIsWhatTheProtoDescribes(t *testing.T) {
	f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) {
		ok(w, analyzeReply(1, `{"snorm": 99.97}`, ""))
	}}
	c := f.start(t)
	r, err := c.AnalyzeFile(ctx(t), "/blobs/qw.invoices.memo.bin", Parameters{CSThreshold: 2048})
	if err != nil {
		t.Fatal(err)
	}
	if f.method != "AnalyzeFile" || f.protocol != "HTTP/2.0" {
		t.Errorf("called %q over %s", f.method, f.protocol)
	}
	if got := f.header.Get("Content-Type"); got != "application/grpc" {
		t.Errorf("content type %q", got)
	}
	if f.header.Get("Grpc-Timeout") == "" {
		t.Error("the caller's deadline was not passed on")
	}
	var path string
	var cs uint64
	eachField(f.request, func(num, wire int, _ uint64, b []byte) {
		switch num {
		case 1:
			path = string(b)
		case 2:
			eachField(b, func(num, wire int, v uint64, _ []byte) {
				if num == 2 {
					cs = v
				}
			})
		}
	})
	if path != "/blobs/qw.invoices.memo.bin" || cs != 2048 {
		t.Errorf("server decoded path %q and cs_threshold %d", path, cs)
	}
	if r.Classification != Encrypted || r.NormalisedEntropy() != 99.97 {
		t.Errorf("got %s at %.2f%%", r.Classification, r.NormalisedEntropy())
	}
}

// Zero parameters are left out entirely, which the proto defines as "use the
// server's defaults" -- sending cs_threshold=0 would instead mean judge
// anything, however small.
func TestZeroParametersAreNotSent(t *testing.T) {
	f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) { ok(w, analyzeReply(2, "", "")) }}
	c := f.start(t)
	if _, err := c.AnalyzeFile(ctx(t), "/x", Parameters{}); err != nil {
		t.Fatal(err)
	}
	eachField(f.request, func(num, _ int, _ uint64, _ []byte) {
		if num == 2 {
			t.Error("an empty Parameters sent an AlgorithmParameters message")
		}
	})
}

// Every classification the proto defines comes back under its own name, and a
// number the proto does not define yet is not mistaken for one it does.
func TestEveryClassificationIsNamed(t *testing.T) {
	for n, want := range append(byNumber, Classification("UNKNOWN_42")) {
		num := uint64(n)
		if n == len(byNumber) {
			num = 42
		}
		f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) {
			ok(w, analyzeReply(num, "", "why"))
		}}
		r, err := f.start(t).AnalyzeFile(ctx(t), "/x", Parameters{})
		if err != nil {
			t.Fatal(err)
		}
		if r.Classification != want {
			t.Errorf("classification %d read as %s, want %s", num, r.Classification, want)
		}
		if r.ErrorMessage != "why" {
			t.Errorf("error message %q", r.ErrorMessage)
		}
	}
}

// An absent classification field is proto3's zero, UNSPECIFIED -- never
// silently one of the verdicts.
func TestAnEmptyAnswerIsUnspecified(t *testing.T) {
	f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) { ok(w, nil) }}
	r, err := f.start(t).AnalyzeFile(ctx(t), "/x", Parameters{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Classification != Unspecified {
		t.Errorf("an empty answer read as %s", r.Classification)
	}
}

// Fields a newer ED adds, of any wire type, are skipped rather than refused.
func TestFieldsAddedLaterAreSkipped(t *testing.T) {
	msg := analyzeReply(1, "", "")
	msg = binary.AppendUvarint(msg, 9<<3|wireFixed32)
	msg = append(msg, 1, 2, 3, 4)
	msg = binary.AppendUvarint(msg, 10<<3|wireFixed64)
	msg = append(msg, 1, 2, 3, 4, 5, 6, 7, 8)
	msg = appendBytesField(msg, 11, []byte("new"))
	msg = appendVarintField(msg, 12, 7)
	f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) { ok(w, msg) }}
	r, err := f.start(t).AnalyzeFile(ctx(t), "/x", Parameters{})
	if err != nil || r.Classification != Encrypted {
		t.Fatalf("got %v, %v", r.Classification, err)
	}
}

// A non-OK status is an error carrying the server's own words, whether it
// arrives as a trailer or, with no message at all, as a header.
func TestAStatusIsAnError(t *testing.T) {
	for name, reply := range map[string]func(string, []byte, http.ResponseWriter){
		"trailer": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
			w.WriteHeader(200)
			w.Header().Set("Grpc-Status", "4")
			w.Header().Set("Grpc-Message", "Analysis%20timed%20out%20after%202.0s")
		},
		"trailers-only": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Grpc-Status", "4")
			w.Header().Set("Grpc-Message", "Analysis%20timed%20out%20after%202.0s")
			w.WriteHeader(200)
		},
	} {
		f := &fake{reply: reply}
		_, err := f.start(t).AnalyzeFile(ctx(t), "/x", Parameters{})
		var se *StatusError
		if !errors.As(err, &se) || se.Code != 4 || se.Message != "Analysis timed out after 2.0s" {
			t.Errorf("%s: got %v", name, err)
		}
		if err != nil && !strings.Contains(err.Error(), "DEADLINE_EXCEEDED") {
			t.Errorf("%s: %v does not name the status", name, err)
		}
	}
}

// Answers that are not a well-formed gRPC message are refused, never read as
// a verdict.
func TestAMalformedAnswerIsRefused(t *testing.T) {
	for name, reply := range map[string]func(string, []byte, http.ResponseWriter){
		"no status": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Write([]byte{0, 0, 0, 0, 0})
		},
		"not a number": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Grpc-Status", "ok")
			w.WriteHeader(200)
		},
		"HTTP error": func(_ string, _ []byte, w http.ResponseWriter) {
			w.WriteHeader(http.StatusServiceUnavailable)
		},
		"short frame": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Trailer", "Grpc-Status")
			w.Write([]byte{0, 0})
			w.Header().Set("Grpc-Status", "0")
		},
		"length mismatch": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Trailer", "Grpc-Status")
			w.Write([]byte{0, 0, 0, 0, 9, 8})
			w.Header().Set("Grpc-Status", "0")
		},
		"compressed": func(_ string, _ []byte, w http.ResponseWriter) {
			w.Header().Set("Trailer", "Grpc-Status")
			w.Write([]byte{1, 0, 0, 0, 0})
			w.Header().Set("Grpc-Status", "0")
		},
		"truncated field": func(_ string, _ []byte, w http.ResponseWriter) {
			ok(w, []byte{2<<3 | wireBytes, 50, 'x'})
		},
	} {
		f := &fake{reply: reply}
		if r, err := f.start(t).AnalyzeFile(ctx(t), "/x", Parameters{}); err == nil {
			t.Errorf("%s: read as %s", name, r.Classification)
		}
	}
}

func TestAnUnreachableServerIsAnError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	c, err := New(addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.HealthCheck(ctx(t)); err == nil {
		t.Error("a health check against nothing succeeded")
	}
}

// The health check must see its own nonce back; any other answer means the
// thing answering is not a working ED.
func TestHealthCheckEchoesTheNonce(t *testing.T) {
	f := &fake{reply: func(_ string, req []byte, w http.ResponseWriter) { ok(w, req) }}
	c := f.start(t)
	if err := c.HealthCheck(ctx(t)); err != nil {
		t.Fatal(err)
	}
	if f.method != "HealthCheck" {
		t.Errorf("called %q", f.method)
	}

	wrong := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) {
		ok(w, appendVarintField(nil, 1, 1))
	}}
	if err := wrong.start(t).HealthCheck(ctx(t)); err == nil || !strings.Contains(err.Error(), "nonce") {
		t.Errorf("a wrong nonce was accepted: %v", err)
	}
}

func TestAddresses(t *testing.T) {
	for _, good := range []string{"127.0.0.1:50051", "http://ed:80", "localhost:1/"} {
		if _, err := New(good); err != nil {
			t.Errorf("%q refused: %v", good, err)
		}
	}
	for _, bad := range []string{"https://ed:443", "http://", "::nope"} {
		if _, err := New(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestNormalisedEntropyWithoutAReport(t *testing.T) {
	for _, rep := range []string{"", "not json", `{"filename": "x"}`} {
		if e := (Result{ReportJSON: rep}).NormalisedEntropy(); e != 0 {
			t.Errorf("%q read as %.2f", rep, e)
		}
	}
}

func TestCorruptionUsesExistingAnalyzeFileFields(t *testing.T) {
	f := &fake{reply: func(_ string, _ []byte, w http.ResponseWriter) { ok(w, analyzeReply(7, "", "")) }}
	c := f.start(t)
	r, err := c.AnalyzeFile(ctx(t), "/damaged.gz", Parameters{EnableCorruptionDetection: true, MaxCorruptionRead: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var enabled, limit uint64
	if err := eachField(f.request, func(num, wire int, v uint64, _ []byte) {
		if num == 3 && wire == wireVarint {
			enabled = v
		}
		if num == 4 && wire == wireVarint {
			limit = v
		}
	}); err != nil {
		t.Fatal(err)
	}
	if f.method != "AnalyzeFile" || enabled != 1 || limit != 1<<20 || r.Classification != Corrupt {
		t.Fatalf("method=%s flag=%d limit=%d result=%s", f.method, enabled, limit, r.Classification)
	}
}
