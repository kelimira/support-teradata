// Package ed calls Elastio's encryption detector (ED) over gRPC: the
// EncryptionDetector service of ED's own server, built from the elastio/ed
// commit pinned at third_party/ed.
//
// THE CONTRACT IS ED'S PROTO, NOT ITS CODE. The earlier stand-in imported ED's
// Python modules from a local checkout, which is an internal layout that ED
// has since replaced with a native engine, and which existed on one machine.
// The proto (github.com/elastio/ed, protos/encryption_detector.proto) is what
// omen and omen-stack build against, so it is what this builds against.
//
// NO gRPC LIBRARY. Quell carries one dependency deliberately, and the three
// messages used here are small enough to encode by hand: a unary gRPC call is
// an HTTP/2 POST of one length-prefixed protobuf message, and the standard
// library speaks unencrypted HTTP/2 since Go 1.24. What that costs is that a
// change to ED's proto is not a compile error here -- so the integration test
// runs against the pinned ED in CI and nightly -- and against each new ED
// commit Dependabot proposes -- and a contract change fails there instead.
//
// ED resolves a file path ON ITS OWN FILESYSTEM. The caller and the server
// must share the directory, at the same path; scripts/ed-server.sh mounts it
// that way.
package ed

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Classification is ED's verdict, named as the proto names it without the
// CLASSIFICATION_ prefix. The names are what a verdict file records.
type Classification string

const (
	Unspecified  Classification = "UNSPECIFIED"
	Encrypted    Classification = "ENCRYPTED"
	NotEncrypted Classification = "NOT_ENCRYPTED"
	NotTestable  Classification = "NOT_TESTABLE"
	Inconclusive Classification = "INCONCLUSIVE"
	Error        Classification = "ERROR"
	FileNotFound Classification = "FILE_NOT_FOUND"
	Corrupt      Classification = "CORRUPT"
)

// byNumber is AnalyzeFileResponse.Classification, in proto order.
var byNumber = []Classification{
	Unspecified, Encrypted, NotEncrypted, NotTestable, Inconclusive, Error, FileNotFound, Corrupt,
}

// Result is one AnalyzeFile answer.
type Result struct {
	Classification Classification
	// ReportJSON is ED's own account of how it decided, verbatim.
	ReportJSON string
	// ErrorMessage is set for ERROR and FILE_NOT_FOUND.
	ErrorMessage string
}

// NormalisedEntropy is the normalised Shannon entropy ED measured, as a
// percentage, read from its report. Zero when the report does not carry one --
// a file ED did not test, or an error.
func (r Result) NormalisedEntropy() float64 {
	var rep struct {
		SNorm float64 `json:"snorm"`
	}
	if json.Unmarshal([]byte(r.ReportJSON), &rep) != nil {
		return 0
	}
	return rep.SNorm
}

// Parameters overrides ED's algorithm parameters. A zero field selects the
// server's own default, which is what the proto specifies.
type Parameters struct {
	// CSThreshold is the smallest input, in bytes, ED will judge.
	CSThreshold               int32
	EnableCorruptionDetection bool
	MaxCorruptionRead         uint64
}

// StatusError is a gRPC call that the server answered with a non-OK status.
type StatusError struct {
	Code    int
	Message string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("encryption detector answered gRPC status %d (%s): %s", e.Code, codeName(e.Code), e.Message)
}

// Client calls one ED server.
type Client struct {
	base string
	http *http.Client
}

const service = "/encryption_detector.EncryptionDetector/"

// New returns a client for the server at addr: host:port, or an http:// URL.
// TLS is not spoken; ED is deployed as a local sidecar, as it is in the data
// plane.
func New(addr string) (*Client, error) {
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	u, err := url.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("encryption detector address %q: %w", addr, err)
	}
	if u.Scheme != "http" || u.Host == "" {
		return nil, fmt.Errorf("encryption detector address %q: want host:port or http://host:port", addr)
	}
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)
	tr := &http.Transport{
		Protocols:   &p,
		DialContext: (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
	}
	return &Client{base: strings.TrimRight(u.String(), "/"), http: &http.Client{Transport: tr}}, nil
}

// Close releases the connection.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// HealthCheck asks one of ED's workers -- not only its gRPC thread -- to echo
// a nonce, which is the proto's definition of a server able to answer.
func (c *Client) HealthCheck(ctx context.Context) error {
	nonce := int32(time.Now().UnixNano() & 0x3fffffff)
	var req []byte
	req = appendVarintField(req, 1, uint64(nonce))
	resp, err := c.call(ctx, "HealthCheck", req)
	if err != nil {
		return err
	}
	var got int32
	err = eachField(resp, func(num int, wire int, v uint64, _ []byte) {
		if num == 1 && wire == wireVarint {
			got = int32(v)
		}
	})
	if err != nil {
		return fmt.Errorf("encryption detector health check: %w", err)
	}
	if got != nonce {
		return fmt.Errorf("encryption detector health check: sent nonce %d, got %d back", nonce, got)
	}
	return nil
}

// AnalyzeFile asks ED about one file, by its path on the server's filesystem.
// The context's deadline becomes the gRPC deadline, which ED honours as its
// analysis timeout.
func (c *Client) AnalyzeFile(ctx context.Context, path string, p Parameters) (Result, error) {
	var params []byte
	if p.CSThreshold != 0 {
		params = appendVarintField(params, 2, uint64(uint32(p.CSThreshold)))
	}
	var req []byte
	req = appendBytesField(req, 1, []byte(path))
	if params != nil {
		req = appendBytesField(req, 2, params)
	}
	if p.EnableCorruptionDetection {
		req = appendVarintField(req, 3, 1)
		if p.MaxCorruptionRead > 0 {
			req = appendVarintField(req, 4, p.MaxCorruptionRead)
		}
	}
	resp, err := c.call(ctx, "AnalyzeFile", req)
	if err != nil {
		return Result{}, err
	}
	var r Result
	r.Classification = Unspecified
	err = eachField(resp, func(num int, wire int, v uint64, b []byte) {
		switch {
		case num == 1 && wire == wireVarint:
			if v < uint64(len(byNumber)) {
				r.Classification = byNumber[v]
			} else {
				r.Classification = Classification("UNKNOWN_" + strconv.FormatUint(v, 10))
			}
		case num == 2 && wire == wireBytes:
			r.ReportJSON = string(b)
		case num == 3 && wire == wireBytes:
			r.ErrorMessage = string(b)
		}
	})
	if err != nil {
		return Result{}, fmt.Errorf("encryption detector answer for %s: %w", path, err)
	}
	return r, nil
}

// call makes one unary gRPC call and returns the response message.
func (c *Client) call(ctx context.Context, method string, msg []byte) ([]byte, error) {
	body := make([]byte, 5, 5+len(msg))
	binary.BigEndian.PutUint32(body[1:], uint32(len(msg)))
	body = append(body, msg...)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+service+method, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("TE", "trailers")
	if dl, ok := ctx.Deadline(); ok {
		ms := time.Until(dl).Milliseconds()
		if ms < 1 {
			ms = 1
		}
		req.Header.Set("Grpc-Timeout", strconv.FormatInt(ms, 10)+"m")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("encryption detector at %s: %w", c.base, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("encryption detector at %s: HTTP %s", c.base, resp.Status)
	}
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("encryption detector at %s: reading answer: %w", c.base, err)
	}

	// The status is a trailer, or a header when the server answers with no
	// message at all ("trailers-only"). Trailers are populated once the body
	// has been read to the end.
	status := resp.Trailer.Get("Grpc-Status")
	message := resp.Trailer.Get("Grpc-Message")
	if status == "" {
		status, message = resp.Header.Get("Grpc-Status"), resp.Header.Get("Grpc-Message")
	}
	if status == "" {
		return nil, fmt.Errorf("encryption detector at %s: answer carried no gRPC status", c.base)
	}
	code, err := strconv.Atoi(status)
	if err != nil {
		return nil, fmt.Errorf("encryption detector at %s: gRPC status %q", c.base, status)
	}
	if code != 0 {
		if m, err := url.PathUnescape(message); err == nil {
			message = m
		}
		return nil, &StatusError{Code: code, Message: message}
	}

	if len(payload) < 5 {
		return nil, fmt.Errorf("encryption detector at %s: answer of %d bytes is not a gRPC message", c.base, len(payload))
	}
	if payload[0] != 0 {
		return nil, fmt.Errorf("encryption detector at %s: answer is compressed, which was not asked for", c.base)
	}
	n := binary.BigEndian.Uint32(payload[1:5])
	if uint64(n) != uint64(len(payload)-5) {
		return nil, fmt.Errorf("encryption detector at %s: answer declares %d bytes and carries %d", c.base, n, len(payload)-5)
	}
	return payload[5:], nil
}

// The protobuf wire format, only as much of it as these messages use.

const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5
)

func appendVarintField(b []byte, num int, v uint64) []byte {
	b = binary.AppendUvarint(b, uint64(num)<<3|wireVarint)
	return binary.AppendUvarint(b, v)
}

func appendBytesField(b []byte, num int, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(num)<<3|wireBytes)
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

var errTruncated = errors.New("truncated protobuf message")

// eachField walks a message, handing each field to fn. Fields of a wire type
// this package never reads are skipped, as protobuf requires, so a field ED
// adds later does not break an older client.
func eachField(b []byte, fn func(num, wire int, v uint64, bs []byte)) error {
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return errTruncated
		}
		b = b[n:]
		num, wire := int(tag>>3), int(tag&7)
		switch wire {
		case wireVarint:
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return errTruncated
			}
			b = b[n:]
			fn(num, wire, v, nil)
		case wireBytes:
			l, n := binary.Uvarint(b)
			if n <= 0 || l > uint64(len(b)-n) || l > math.MaxInt32 {
				return errTruncated
			}
			fn(num, wire, 0, b[n:n+int(l)])
			b = b[n+int(l):]
		case wireFixed64:
			if len(b) < 8 {
				return errTruncated
			}
			b = b[8:]
		case wireFixed32:
			if len(b) < 4 {
				return errTruncated
			}
			b = b[4:]
		default:
			return fmt.Errorf("protobuf wire type %d is not supported", wire)
		}
	}
	return nil
}

func codeName(c int) string {
	names := []string{"OK", "CANCELLED", "UNKNOWN", "INVALID_ARGUMENT", "DEADLINE_EXCEEDED",
		"NOT_FOUND", "ALREADY_EXISTS", "PERMISSION_DENIED", "RESOURCE_EXHAUSTED",
		"FAILED_PRECONDITION", "ABORTED", "OUT_OF_RANGE", "UNIMPLEMENTED", "INTERNAL",
		"UNAVAILABLE", "DATA_LOSS", "UNAUTHENTICATED"}
	if c >= 0 && c < len(names) {
		return names[c]
	}
	return "code " + strconv.Itoa(c)
}
