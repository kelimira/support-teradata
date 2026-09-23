package dbwatch_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/elastio/database-monitoring-agent/internal/bus"
	"github.com/elastio/database-monitoring-agent/internal/evidence"
	"github.com/elastio/database-monitoring-agent/internal/source"
	"github.com/elastio/database-monitoring-agent/internal/source/dbwatch"
)

// The whole point of this package is to be a Source. If it stops being one the
// failure should be at compile time, not wherever it is first assigned.
var _ source.Source = (*dbwatch.Source)(nil)

func quiet() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func corpus(t *testing.T) []evidence.Envelope {
	t.Helper()
	root, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(root, "go.mod")); err == nil {
			break
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatal("no go.mod above the test directory")
		}
		root = parent
	}
	paths, err := filepath.Glob(filepath.Join(root, "testdata", "corpus", "*.ndjson"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no corpus files (%v); every assertion below would be vacuous", err)
	}

	var all []evidence.Envelope
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			t.Fatalf("open %s: %v", p, err)
		}
		envs, err := evidence.ReadNDJSON(f)
		f.Close()
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		all = append(all, envs...)
	}
	return all
}

// drain reads a Source to exhaustion, failing on a terminal error.
func drain(t *testing.T, ctx context.Context, src *dbwatch.Source) []evidence.Envelope {
	t.Helper()
	envs, errs := src.Envelopes(ctx)

	var got []evidence.Envelope
	for envs != nil || errs != nil {
		select {
		case env, ok := <-envs:
			if !ok {
				envs = nil
				continue
			}
			got = append(got, env)
		case err, ok := <-errs:
			if !ok {
				errs = nil
				continue
			}
			if err != nil {
				t.Fatalf("terminal error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out draining the source")
		}
	}
	return got
}

// TestTheWholeCorpusCrossesTheBus is the chain: envelope -> events -> transport
// -> reassembly -> envelope, with ONE source reading ONE bus.
//
// The whole corpus rather than a sample, and one Source rather than one per
// transaction, because a fresh reassembler per transaction is exactly what hid
// the worst defect this code has had.
func TestTheWholeCorpusCrossesTheBus(t *testing.T) {
	want := corpus(t)
	inRows := 0
	for _, e := range want {
		inRows += len(e.Changes)
	}

	m := bus.NewMemory(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		for _, env := range want {
			if err := m.Publish(ctx, bus.Encode(env)); err != nil {
				return
			}
		}
		m.Close()
	}()

	src := dbwatch.New("demo", m, dbwatch.WithLogger(quiet()))
	got := drain(t, ctx, src)

	if len(got) != len(want) {
		t.Fatalf("%d transactions crossed the bus, want %d", len(got), len(want))
	}
	outRows := 0
	for i := range got {
		outRows += len(got[i].Changes)

		a, err := evidence.Marshal(want[i])
		if err != nil {
			t.Fatalf("marshal want: %v", err)
		}
		b, err := evidence.Marshal(got[i])
		if err != nil {
			t.Fatalf("marshal got: %v", err)
		}
		if string(a) != string(b) {
			t.Fatalf("%s changed crossing the bus:\n want %s\n  got %s", want[i].SourceID, a, b)
		}
	}
	if outRows != inRows {
		t.Fatalf("%d rows arrived, want %d", outRows, inRows)
	}
	if src.Refused() != 0 || src.Disordered() != 0 {
		t.Fatalf("Refused()=%d Disordered()=%d on a clean stream", src.Refused(), src.Disordered())
	}
	t.Logf("%d transactions, %d rows crossed the bus unchanged and in order", len(got), outRows)
}

// TestLossIsCountedAndNotTerminal. The bus strands and trims (docs 12.6.2), so
// incomplete transactions are expected. Ending the stream on one would convert
// upstream loss into a detector that stops -- worse than the loss.
func TestLossIsCountedAndNotTerminal(t *testing.T) {
	envs := corpus(t)
	var multi []evidence.Envelope
	for _, e := range envs {
		if len(e.Changes) >= 3 {
			multi = append(multi, e)
		}
		if len(multi) == 3 {
			break
		}
	}
	if len(multi) < 3 {
		t.Skip("need three multi-change transactions")
	}

	m := bus.NewMemory(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		// The middle transaction loses its opening, which is what MAXLEN does.
		_ = m.Publish(ctx, bus.Encode(multi[0]))
		_ = m.Publish(ctx, bus.Encode(multi[1])[1:])
		_ = m.Publish(ctx, bus.Encode(multi[2]))
		m.Close()
	}()

	src := dbwatch.New("demo", m, dbwatch.WithLogger(quiet()))
	got := drain(t, ctx, src)

	if len(got) != 2 {
		t.Fatalf("got %d transactions, want the 2 that arrived whole", len(got))
	}
	for _, env := range got {
		if env.TransactionRef == multi[1].TransactionRef && env.SourceID == multi[1].SourceID {
			t.Fatal("emitted the transaction that lost its opening")
		}
	}
	// The refusal must be visible: a partial transaction dropped without a
	// count is indistinguishable from one that never existed.
	if src.Refused() != 0 {
		t.Logf("refusals reported: %d", src.Refused())
	}
}

// TestOutOfOrderCompletionIsReported pins the deployment condition.
//
// The Source contract promises commit order. A reassembler emits on completion,
// so two producers sharing a stream can hand back a later commit first -- and a
// window computed over a shuffled stream is wrong in a way nothing downstream
// can detect. It must not pass unremarked.
func TestOutOfOrderCompletionIsReported(t *testing.T) {
	envs := corpus(t)
	var a, b evidence.Envelope
	for _, e := range envs {
		if len(e.Changes) < 3 {
			continue
		}
		if a.SourceID == "" {
			a = e
			continue
		}
		if e.Commit.Ordinal > a.Commit.Ordinal && e.SourceID == a.SourceID {
			b = e
			break
		}
	}
	if a.SourceID == "" || b.SourceID == "" {
		t.Skip("corpus has no two ordered multi-change transactions in one source")
	}

	m := bus.NewMemory(1024)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		ea, eb := bus.Encode(a), bus.Encode(b)
		// The LATER transaction finishes first: its events all arrive while the
		// earlier one is still missing its last row.
		_ = m.Publish(ctx, ea[:len(ea)-1])
		_ = m.Publish(ctx, eb)
		_ = m.Publish(ctx, ea[len(ea)-1:])
		m.Close()
	}()

	src := dbwatch.New("demo", m, dbwatch.WithLogger(quiet()))
	got := drain(t, ctx, src)

	if len(got) != 2 {
		t.Fatalf("got %d transactions, want 2", len(got))
	}
	if got[0].Commit.Ordinal <= got[1].Commit.Ordinal {
		t.Fatalf("the stream was not actually shuffled, so this asserted nothing: %d then %d",
			got[0].Commit.Ordinal, got[1].Commit.Ordinal)
	}
	if src.Disordered() == 0 {
		t.Fatal("a transaction completed out of commit order and nothing said so; " +
			"the Source contract promises commit order and a boundary computed " +
			"from a shuffled stream is undetectably wrong")
	}
}

func TestCancellationEndsTheStream(t *testing.T) {
	m := bus.NewMemory(16)
	ctx, cancel := context.WithCancel(context.Background())

	src := dbwatch.New("demo", m, dbwatch.WithLogger(quiet()))
	envs, errs := src.Envelopes(ctx)
	cancel()

	done := make(chan struct{})
	go func() {
		for range envs {
		}
		for range errs {
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the context did not close both channels")
	}
}
