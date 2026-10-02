package content

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/elastio/database-monitoring-agent/internal/ed"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/scanfixture"
)

type integrityDetector struct {
	data   [][]byte
	failAt int
	result *ed.Result
}

func (d *integrityDetector) AnalyzeFile(_ context.Context, path string, p ed.Parameters) (ed.Result, error) {
	if !p.EnableCorruptionDetection {
		return ed.Result{}, errors.New("wrong scan mode")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return ed.Result{}, err
	}
	if d.result != nil {
		return *d.result, nil
	}
	d.data = append(d.data, b)
	if d.failAt > 0 && len(d.data) == d.failAt {
		return ed.Result{}, errors.New("offline")
	}
	if bytes.Equal(b, scanfixture.CorruptedGzip()) {
		return ed.Result{Classification: ed.Corrupt}, nil
	}
	return ed.Result{Classification: ed.Inconclusive}, nil
}

func TestIntegrityKeepsWholeValuesAndPreservesPositiveOnFailure(t *testing.T) {
	d := &integrityDetector{failAt: 3}
	a, dir := analyzer(t, d)
	values := map[Column][]IntegrityValue{memo: {{Value: `\x` + hex.EncodeToString(scanfixture.Gzip()), Binary: true}, {Value: `\x` + hex.EncodeToString(scanfixture.CorruptedGzip()), Binary: true}, {Value: "unavailable"}}}
	got, err := a.AnalyzeIntegrity(context.Background(), values)
	if err == nil || len(got) != 1 || got[0].Values != 1 || !got[0].Sampled {
		t.Fatalf("got %+v/%v", got, err)
	}
	if !bytes.Equal(d.data[0], scanfixture.Gzip()) || !bytes.Equal(d.data[1], scanfixture.CorruptedGzip()) {
		t.Fatal("format boundary was changed")
	}
	files, _ := os.ReadDir(dir)
	if len(files) != 0 {
		t.Fatal("scratch values retained")
	}
}

func TestIntegrityCollectorBoundsPendingAndCommittedAndDiscardsReplay(t *testing.T) {
	c := &IntegrityCollector{}
	value := strings.Repeat("x", IntegrityMaxValueBytes)
	write := func(op evidence.Operation, v string) {
		c.Observe(evidence.Change{Operation: op, Schema: "public", Table: "docs", New: map[string]*string{"body": &v}})
	}
	for i := 0; i < 1000; i++ {
		write(evidence.OpInsert, value)
	}
	if c.bytes > IntegrityMaxHeldBytes || len(c.items) > IntegrityMaxValues {
		t.Fatal("pending transaction unbounded")
	}
	c.Commit(10)
	write(evidence.OpUpdate, "duplicate")
	c.Commit(10)
	write(evidence.OpUpdate, "uncommitted")
	c.Discard()
	got := c.Take(10)
	for _, v := range got[Column{"public.docs", "body"}] {
		if v.Value != value {
			t.Fatal("replay or uncommitted value retained")
		}
	}
	if c.bytes != 0 || len(c.items) != 0 {
		t.Fatal("values retained after window")
	}
	write(evidence.OpUpdate, strings.Repeat("x", IntegrityMaxValueBytes+1))
	if len(c.items) != 0 {
		t.Fatal("oversized value was retained or truncated")
	}
	write(evidence.OpDelete, "deleted")
	c.Pause()
	write(evidence.OpInsert, "off")
	c.Resume()
	write(evidence.OpInsert, "on")
	c.Commit(11)
	if got := c.Take(11); len(got[Column{"public.docs", "body"}]) != 1 {
		t.Fatalf("pause/resume: %v", got)
	}
}

func TestEncryptionVerdictsNeverProveCorruptionClean(t *testing.T) {
	for _, classification := range []ed.Classification{ed.NotEncrypted, ed.Encrypted, ed.Inconclusive, ed.NotTestable, ed.Error, ed.FileNotFound, ed.Unspecified} {
		t.Run(string(classification), func(t *testing.T) {
			a, _ := analyzer(t, &integrityDetector{result: &ed.Result{Classification: classification, ReportJSON: `{"decision":"NotCorrupt"}`}})
			got, err := a.AnalyzeCorruptionValue(context.Background(), "ordinary text", false)
			if err != nil || got != "inconclusive" {
				t.Fatalf("got %s/%v", got, err)
			}
		})
	}
}
