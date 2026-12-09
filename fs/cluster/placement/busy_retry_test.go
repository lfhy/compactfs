package placement

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestPutImmutableRetriesDefinitiveCapacityBusy(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	ctx := context.Background()
	busy := top.nodes["node-0"]
	busy.busy.Store(3)
	payload := bytes.Repeat([]byte("capacity retry"), 1024)
	if err := s.PutImmutable(ctx, "chunks/busy", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("put with transient capacity refusal: %v", err)
	}
	if got := busy.busy.Load(); got != 0 {
		t.Fatalf("injected busy responses left=%d, want 0", got)
	}
	record, err := s.record(ctx, "chunks/busy")
	if err != nil {
		t.Fatalf("record after retried put: %v", err)
	}
	if len(record.Replicas) != Replicas {
		t.Fatalf("replicas=%d, want %d", len(record.Replicas), Replicas)
	}
	if got := readObject(t, s, "chunks/busy"); !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch after retried put: %d bytes", len(got))
	}
}

func TestPutImmutableRetriesCapacityBusyBeyondPreviousTenAttemptBudget(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	ctx := context.Background()
	busy := top.nodes["node-0"]
	// Saturation from more concurrent writers than Data operation slots can
	// outlast the historical ten-attempt (~1.9s) budget. This exact pre-
	// admission refusal is safe to resend with the same immutable transfer.
	busy.busy.Store(12)
	payload := bytes.Repeat([]byte("extended capacity retry"), 1024)
	if err := s.PutImmutable(ctx, "chunks/extended-busy", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatalf("put with twelve transient capacity refusals: %v", err)
	}
	if got := busy.busy.Load(); got != 0 {
		t.Fatalf("injected busy responses left=%d, want 0", got)
	}
	if got := readObject(t, s, "chunks/extended-busy"); !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch after extended retry: %d bytes", len(got))
	}
}

func TestPutImmutableFailsAfterBoundedCapacityBusy(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	ctx := context.Background()
	busy := top.nodes["node-0"]
	busy.busy.Store(1 << 20)
	payload := bytes.Repeat([]byte("persistent capacity refusal"), 1024)
	err := s.PutImmutable(ctx, "chunks/persistent-busy", bytes.NewReader(payload), int64(len(payload)))
	if err == nil {
		t.Fatal("put succeeded despite persistent capacity refusal")
	}
	if !clusterdata.IsCapacityBusy(err) {
		t.Fatalf("bounded retry should surface the final pre-admission refusal, got %v", err)
	}
	if got, want := busy.busy.Load(), int64((1<<20)-replicaBusyAttempts); got != want {
		t.Fatalf("injected busy responses left=%d, want %d", got, want)
	}
	if _, err := s.Lookup(ctx, "chunks/persistent-busy"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("failed put left a placement record: %v", err)
	}
}
