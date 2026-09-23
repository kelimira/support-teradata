package pgoutput_test

import (
	"bufio"
	"encoding/hex"
	"os"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/pgoutput"
)

// captured reads the real bytes committed at testdata/pgoutput/capture.hex.
//
// They were taken off a live PostgreSQL 15, not written by hand. A decoder
// graded only against messages its author composed tests what the author
// believed the protocol to be, which is the error the prototype made when it
// requested pgoutput and fed the bytes to a text parser.
func captured(t *testing.T) [][]byte {
	t.Helper()
	f, err := os.Open("../../testdata/pgoutput/capture.hex")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var out [][]byte
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for sc.Scan() {
		if len(sc.Text()) == 0 {
			continue
		}
		b, err := hex.DecodeString(sc.Text())
		if err != nil {
			t.Fatalf("fixture line is not hex: %v", err)
		}
		out = append(out, b)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if len(out) == 0 {
		t.Fatal("the capture fixture is empty; this test would prove nothing")
	}
	return out
}

// Every captured message decodes. A decoder that errors on real traffic is not
// a decoder, and one that silently skips what it cannot read is worse.
func TestEveryCapturedMessageDecodes(t *testing.T) {
	msgs := captured(t)
	seen := map[string]int{}

	for i, m := range msgs {
		v, err := pgoutput.Decode(m)
		if err != nil {
			t.Errorf("message %d (%q, %d bytes): %v", i, rune(m[0]), len(m), err)
			continue
		}
		switch v.(type) {
		case pgoutput.Begin:
			seen["begin"]++
		case pgoutput.Commit:
			seen["commit"]++
		case pgoutput.Relation:
			seen["relation"]++
		case pgoutput.Insert:
			seen["insert"]++
		case pgoutput.Update:
			seen["update"]++
		case pgoutput.Delete:
			seen["delete"]++
		case pgoutput.Truncate:
			seen["truncate"]++
		default:
			t.Errorf("message %d decoded to an unexpected type %T", i, v)
		}
	}

	// The denominator. A capture missing a message type grades nothing about it,
	// and "every message decoded" over a capture with no deletes is a claim
	// about an empty set.
	for _, want := range []string{"begin", "commit", "relation", "insert", "update", "delete", "truncate"} {
		if seen[want] == 0 {
			t.Errorf("the capture contains no %s message, so nothing was graded about it", want)
		}
	}
	t.Logf("decoded %d captured messages: %v", len(msgs), seen)
}

// THE REASON THIS PACKAGE REPLACES internal/capture.
//
// test_decoding marks no column as the key, which forced an inference from the
// column being named "id" and silently changed feature values on any table where
// it was not. The Relation message carries the answer.
func TestTheRelationMessageNamesTheKeyColumns(t *testing.T) {
	var relations []pgoutput.Relation
	for _, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			continue
		}
		if r, ok := v.(pgoutput.Relation); ok {
			relations = append(relations, r)
		}
	}
	if len(relations) == 0 {
		t.Fatal("no relation messages in the capture")
	}

	for _, r := range relations {
		keys := r.KeyColumns()
		t.Logf("%s.%s replica identity %q, key columns %v", r.Namespace, r.Name, rune(r.ReplicaIdentity), keys)
		if len(keys) == 0 {
			t.Errorf("%s.%s reports no key columns; every captured relation has a primary key",
				r.Namespace, r.Name)
		}
		for _, c := range r.Columns {
			if c.Name == "" {
				t.Errorf("%s.%s has an unnamed column", r.Namespace, r.Name)
			}
		}
	}
}

// A DELETE carries only the replica identity under the default setting, with
// every non-key column sent as NULL. Reading those nulls as values would report
// a deletion of data the stream never described.
func TestADeleteCarriesTheKeyAndNullsElsewhere(t *testing.T) {
	var found bool
	for _, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			continue
		}
		d, ok := v.(pgoutput.Delete)
		if !ok {
			continue
		}
		found = true
		if d.Old.Kind != pgoutput.TupleKey && d.Old.Kind != pgoutput.TupleOld {
			t.Errorf("delete carries tuple kind %q", rune(d.Old.Kind))
		}
		nonNull := 0
		for _, val := range d.Old.Values {
			if !val.Null {
				nonNull++
			}
		}
		if nonNull == 0 {
			t.Error("a delete carried no non-null column at all, so it identifies no row")
		}
	}
	if !found {
		t.Fatal("no delete messages in the capture")
	}
}

// Timestamps are microseconds since 2000-01-01, not since the Unix epoch.
// Reading them as Unix time is off by thirty years and lands every commit in
// 1970 — which still sorts correctly, and is therefore easy to miss.
func TestCommitTimestampsAreInTheRightCentury(t *testing.T) {
	var checked int
	for _, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			continue
		}
		c, ok := v.(pgoutput.Commit)
		if !ok {
			continue
		}
		checked++
		if y := c.CommitTime.Year(); y < 2020 || y > 2100 {
			t.Errorf("commit timestamp is %s — the epoch is wrong", c.CommitTime)
		}
	}
	if checked == 0 {
		t.Fatal("no commit messages in the capture")
	}
	t.Logf("checked %d commit timestamps", checked)
}

// Truncate carries relation OIDs and no row count. The design says so; this
// pins it, because a consumer that assumes a count would silently get zero.
func TestTruncateCarriesRelationsButNoRowCount(t *testing.T) {
	for _, m := range captured(t) {
		v, err := pgoutput.Decode(m)
		if err != nil {
			continue
		}
		if tr, ok := v.(pgoutput.Truncate); ok {
			if len(tr.RelationOIDs) == 0 {
				t.Error("a truncate named no relations")
			}
			t.Logf("truncate: %d relation(s), options %d", len(tr.RelationOIDs), tr.Options)
			return
		}
	}
	t.Fatal("no truncate message in the capture")
}
