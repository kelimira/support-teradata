// Package content gathers the values a window rewrote, so that Elastio's
// encryption detector can be asked what they are.
//
// It decides nothing. Two gates choose what is worth asking about, cheapest
// first -- the relation was rewritten in place, and one column accumulated
// enough to judge -- and the values are decoded out of whatever encoding they
// travelled in, because an analyser must be asked about the data and not its
// transport. What the analyser answers arrives in the rule stage as recorded
// evidence (rules.Config.Encrypted), where it can raise a finding and never
// silence one.
//
// cmd/quell-classify writes what Gather returns to files for cmd/quell-ask-ed;
// the agent holds rewritten values in a Collector and asks the detector itself
// when a window closes (Analyzer).
package content

import (
	"encoding/base64"
	"encoding/hex"
	"sort"
	"strings"

	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/features"
)

// Blob is one column's rewritten values, gathered for an analyser.
type Blob struct {
	Relation string `json:"relation"`
	Column   string `json:"column"`
	// Rows is how many rewritten rows contributed a value.
	Rows int `json:"rows"`
	// Bytes is the size of the file, after sampling and decoding.
	Bytes int `json:"bytes"`
	// Sampled is true when the window held more than the file carries, so a
	// verdict describes a sample and not the whole window.
	Sampled bool `json:"sampled"`
	// Decoded is true when values arrived encoded -- \xHEX or base64 -- and
	// were converted back to the bytes they carry.
	// PostgreSQL renders a binary column that way, and so does Quell for any
	// value that is not valid UTF-8 -- which raw ciphertext never is. Left
	// alone, hex reaches an analyser as sixteen distinct symbols and reads as
	// LESS random than ordinary text, so the plainest form of the attack is
	// the one that would be missed.
	Decoded bool   `json:"decoded"`
	File    string `json:"file"`

	// data is what the analyser is asked about. Unexported, so it never lands
	// in a manifest -- a manifest carrying the values would be a second copy
	// of the customer's data in a file nobody expected to hold one.
	data []byte
}

// Data is the bytes the analyser is asked about.
func (b Blob) Data() []byte { return b.data }

// Column names one column of one relation.
type Column struct{ Relation, Column string }

// Gather applies both gates and returns one entry per column worth asking
// about, ordered so the same window always produces the same manifest.
func Gather(envelopes []evidence.Envelope, minBytes, maxBytes int) []Blob {
	values := map[Column][]string{}
	for _, e := range envelopes {
		for _, c := range e.Changes {
			for col, v := range Rewrite(c) {
				values[col] = append(values[col], v)
			}
		}
	}
	return Blobs(values, nil, Rewritten(envelopes), minBytes, maxBytes)
}

// Rewritten is GATE 1: the relations a window rewrote in place. It is
// features' definition rather than a second one, so a relation counts as
// rewritten exactly where the overwrite detector says it does and the two
// cannot drift apart.
func Rewritten(envelopes []evidence.Envelope) map[string]bool {
	out := map[string]bool{}
	for _, o := range features.Compute(envelopes, nil).Overwritten {
		out[o.Relation] = true
	}
	return out
}

// Rewrite returns the new values one change wrote that are worth asking about:
// every non-null column of an UPDATE except the row's key. Nil for anything
// else.
func Rewrite(c evidence.Change) map[Column]string {
	if c.Operation != evidence.OpUpdate {
		return nil
	}
	rel := c.Schema + "." + c.Table
	var out map[Column]string
	for name, v := range c.New {
		if v == nil {
			continue
		}
		// THE ROW'S KEY IS NOT WHERE CIPHERTEXT GOES. Encrypting a primary
		// key does not rewrite a row, it makes a different row -- an insert
		// and a delete, which is a different attack and a different detector.
		// Skipping key columns keeps a customer's identifiers from leaving for
		// an answer nobody would act on.
		//
		// Unless the key IS the whole row: REPLICA IDENTITY FULL flags every
		// column as identity, so skipping there would skip everything.
		// features.go draws the same distinction for the same reason.
		if !c.KeyIsWholeRow {
			if _, isKey := c.Key[name]; isKey {
				continue
			}
		}
		if out == nil {
			out = map[Column]string{}
		}
		out[Column{rel, name}] = *v
	}
	return out
}

// Blobs applies GATE 2 to values already gathered: one blob per column of a
// rewritten relation that holds at least minBytes, sampled to at most
// maxBytes. presampled marks columns whose values are already a sample of
// what the window wrote, so the verdict says so.
func Blobs(values map[Column][]string, presampled map[Column]bool, rewritten map[string]bool, minBytes, maxBytes int) []Blob {
	out := make([]Blob, 0, len(values))
	for k, vs := range values {
		if !rewritten[k.Relation] {
			continue // GATE 1
		}
		// SAMPLED ACROSS THE WINDOW, never from the front. An analyser reads a
		// bounded prefix, so a blob built in row order lets an attacker who
		// leaves the first rows alone hide behind them.
		data, rows, sampled, decoded := sample(vs, maxBytes)
		if len(data) < minBytes {
			continue // GATE 2
		}
		out = append(out, Blob{
			Relation: k.Relation, Column: k.Column,
			Rows: rows, Bytes: len(data), Sampled: sampled || presampled[k], Decoded: decoded,
			data: data,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Relation != out[j].Relation {
			return out[i].Relation < out[j].Relation
		}
		return out[i].Column < out[j].Column
	})
	return out
}

// sample walks the values at a stride so the result spans the whole window,
// and stops once it holds enough. Deterministic on purpose: replay must
// produce the same bytes, so nothing here draws a random number.
func sample(values []string, maxBytes int) (data []byte, rows int, sampled, decoded bool) {
	stride := 1
	if n := len(values); n > 0 {
		// Rough average size, to spread the stride over the whole window
		// rather than exhausting the budget on the first rows.
		avg := len(values[0])
		if avg < 1 {
			avg = 1
		}
		if want := maxBytes / avg; want > 0 && n > want {
			stride = n / want
		}
	}
	if stride < 1 {
		stride = 1
	}
	buf := make([]byte, 0, maxBytes)
	for i := 0; i < len(values) && len(buf) < maxBytes; i += stride {
		raw, wasHex := decodeValue(values[i])
		decoded = decoded || wasHex
		buf = append(buf, raw...)
		rows++
	}
	if len(buf) > maxBytes {
		buf = buf[:maxBytes]
	}
	return buf, rows, rows < len(values), decoded
}

// decodeValue returns the bytes a value actually carries, undoing the encoding
// it travelled in.
//
// ASK AN ANALYSER ABOUT THE DATA, NOT ABOUT ITS TRANSPORT. Two encodings hide
// content, and both were found by running the real thing rather than reasoning
// about it:
//
//   - \xHEX, which is how PostgreSQL renders a binary column and how Quell
//     renders any value that is not valid UTF-8. Sixteen distinct symbols reads
//     as LESS random than ordinary prose, so the plainest form of the attack is
//     the one that would be missed.
//
//   - base64, when a text column is where the ciphertext had to go. Left
//     encoded it survives one value but not a window: base64 pads to a multiple
//     of four, so concatenating values leaves an "=" marker at a fixed stride,
//     and an analyser's pattern tests correctly call that regular. Measured:
//     5,000 encrypted names read 100.65% entropy and classified NOT ENCRYPTED,
//     on padding alone.
//
// The guards are strict because a wrong decode turns a readable column into
// bytes: a value must be long enough, a whole number of base64 groups, drawn
// only from the alphabet, and it must round-trip. Ordinary prose fails on the
// space character alone.
func decodeValue(v string) ([]byte, bool) {
	if strings.HasPrefix(v, `\x`) {
		if raw, err := hex.DecodeString(v[2:]); err == nil {
			return raw, true
		}
		return []byte(v), false
	}
	if raw, ok := decodeBase64(v); ok {
		return raw, true
	}
	return []byte(v), false
}

// minBase64 is the shortest value worth treating as base64. Short alphanumeric
// codes -- a status, a currency, a two-letter country -- are valid base64 by
// accident, and decoding those would replace a readable column with bytes.
const minBase64 = 24

func decodeBase64(v string) ([]byte, bool) {
	// LINE BREAKS ONLY, never spaces. Base64 is wrapped at a fixed width by
	// every MIME encoder, and PostgreSQL's own encode(bytea,'base64') wraps at
	// 76 characters -- so the values a database actually holds carry newlines,
	// and a decoder that does not expect them rejects real ciphertext.
	// Measured: this is why a column of 5,000 encrypted names went unread.
	//
	// Spaces are deliberately NOT stripped. Prose is rejected because it
	// contains them, and stripping would let "abcd efgh" through as base64.
	v = strings.NewReplacer("\n", "", "\r", "").Replace(v)
	if len(v) < minBase64 || len(v)%4 != 0 {
		return nil, false
	}
	raw, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		return nil, false
	}
	// Round-trip, so only a canonical encoding is decoded. Without this a
	// value that merely parses is accepted, and re-encoding would not give it
	// back -- which is the definition of "this was not base64". Measured: it
	// rejects all 4,000 of a fixed-width identifier column that is base64 by
	// accident.
	if base64.StdEncoding.EncodeToString(raw) != v {
		return nil, false
	}
	return raw, true
}
