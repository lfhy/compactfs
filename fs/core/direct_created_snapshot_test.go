package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type createdSnapshotEngine struct {
	meta.Engine
	syncer  meta.Syncer
	syncs   atomic.Int64
	durable atomic.Bool
}

func (e *createdSnapshotEngine) PrepareReplication(ctx context.Context, fn func(meta.Tx) error) ([]byte, error) {
	return meta.PrepareReplication(ctx, e.Engine, fn)
}

func (e *createdSnapshotEngine) DurableReplicatedCommit() bool { return e.durable.Load() }

func (e *createdSnapshotEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	return e.syncer.Sync(ctx)
}

func newCreatedSnapshotFixture(t *testing.T) (*FileSystem, *createdSnapshotEngine, *createdSnapshotEngine) {
	t.Helper()
	root := t.TempDir()
	logEngine, err := meta.OpenLog(filepath.Join(root, "created-snapshot.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	engine := &createdSnapshotEngine{Engine: logEngine, syncer: logEngine}
	engine.durable.Store(true)
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	fs, err := New(Config{
		Namespace: ns,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &ReadConfig{Workers: 1},
	})
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = fs.Close()
		_ = logEngine.Close()
	})
	return fs, engine, engine
}

func publishCreatedSnapshotFile(t *testing.T, fs *FileSystem, engine meta.Engine, name string, size int64) *File {
	t.Helper()
	plan, err := fs.PrepareCreateFile(t.Context(), 1, name, size)
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(11); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine, "namespace", 11, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	file, err := plan.Publish(11)
	if err != nil {
		t.Fatal(err)
	}
	return file
}

func TestDirectSnapshotReusesExactDurableCreateBarrier(t *testing.T) {
	fs, counted, engine := newCreatedSnapshotFixture(t)
	file := publishCreatedSnapshotFile(t, fs, engine, "created-direct", 1024)
	before := counted.syncs.Load()
	entry, version, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context())
	if err != nil || !ready || entry.Inode != file.Inode() || entry.Size != 1024 || version == "" {
		t.Fatalf("created direct snapshot entry=%+v version=%q ready=%t err=%v", entry, version, ready, err)
	}
	if got := counted.syncs.Load(); got != before {
		t.Fatalf("created direct snapshot repeated metadata sync: %d -> %d", before, got)
	}
	if _, _, ready, err = file.ExternalSnapshotForDirectCreatedWithVersion(t.Context()); err != nil || ready {
		t.Fatalf("created direct proof was not single-use: ready=%t err=%v", ready, err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDirectSnapshotRejectsMutationAfterDurableCreate(t *testing.T) {
	fs, counted, engine := newCreatedSnapshotFixture(t)
	file := publishCreatedSnapshotFile(t, fs, engine, "mutated-direct", 1024)
	if n, err := file.WriteAt(t.Context(), []byte("x"), 0); err != nil || n != 1 {
		t.Fatalf("write after create n=%d err=%v", n, err)
	}
	before := counted.syncs.Load()
	if _, _, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context()); err != nil || ready {
		t.Fatalf("mutated create reused direct proof: ready=%t err=%v", ready, err)
	}
	if _, _, err := file.ExternalSnapshotForDirectWithVersion(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := counted.syncs.Load(); got <= before {
		t.Fatalf("ordinary direct snapshot did not take a fresh metadata barrier: %d -> %d", before, got)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDirectSnapshotCancellationPreservesCreatedProof(t *testing.T) {
	fs, counted, engine := newCreatedSnapshotFixture(t)
	file := publishCreatedSnapshotFile(t, fs, engine, "canceled-direct", 1024)
	before := counted.syncs.Load()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(ctx); !errors.Is(err, context.Canceled) || ready {
		t.Fatalf("canceled created proof ready=%t err=%v", ready, err)
	}
	entry, version, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context())
	if err != nil || !ready || entry.Inode != file.Inode() || version == "" {
		t.Fatalf("canceled created proof was not preserved: entry=%+v ready=%t err=%v", entry, ready, err)
	}
	if got := counted.syncs.Load(); got != before {
		t.Fatalf("canceled proof unexpectedly synchronized metadata: %d -> %d", before, got)
	}
	if _, _, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context()); err != nil || ready {
		t.Fatalf("created proof was reusable after success: ready=%t err=%v", ready, err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestDirectSnapshotCreatedProofRequiresDurableReplication(t *testing.T) {
	fs, counted, engine := newCreatedSnapshotFixture(t)
	engine.durable.Store(false)
	file := publishCreatedSnapshotFile(t, fs, engine, "eventual-direct", 1024)
	before := counted.syncs.Load()
	if _, _, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context()); err != nil || ready {
		t.Fatalf("non-durable create exposed direct proof: ready=%t err=%v", ready, err)
	}
	if got := counted.syncs.Load(); got != before {
		t.Fatalf("non-durable rejected proof unexpectedly synchronized metadata: %d -> %d", before, got)
	}
	if _, _, err := file.ExternalSnapshotForDirectWithVersion(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := counted.syncs.Load(); got <= before {
		t.Fatalf("non-durable fallback did not establish a fresh barrier: %d -> %d", before, got)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCreateFileReusesExactDurableCreateBarrier(t *testing.T) {
	fs, counted, _ := newCreatedSnapshotFixture(t)
	file, err := fs.CreateFile(t.Context(), 1, "ordinary-created-direct", 1024)
	if err != nil {
		t.Fatal(err)
	}
	before := counted.syncs.Load()
	entry, version, ready, err := file.ExternalSnapshotForDirectCreatedWithVersion(t.Context())
	if err != nil || !ready || entry.Inode != file.Inode() || entry.Size != 1024 || version == "" {
		t.Fatalf("ordinary created snapshot entry=%+v version=%q ready=%t err=%v", entry, version, ready, err)
	}
	if got := counted.syncs.Load(); got != before {
		t.Fatalf("ordinary create direct snapshot repeated metadata sync: %d -> %d", before, got)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestCreatedBarrierRejectsWriteBeforeLateMark(t *testing.T) {
	h := &Handle{}
	h.markDirty()
	markCreatedDurable(h, true, true)
	if h.syncSatisfied(true) {
		t.Fatal("late create mark covered a concurrent write")
	}
	if generation, ok := h.takeCreatedDirectSnapshot(); ok {
		t.Fatalf("late create mark exposed generation %d", generation)
	}
}

func TestCreatedBarrierRejectsNonFreshHandle(t *testing.T) {
	h := &Handle{}
	markCreatedDurable(h, false, true)
	if h.syncSatisfied(true) {
		t.Fatal("non-fresh handle inherited create durability")
	}
	if generation, ok := h.takeCreatedDirectSnapshot(); ok {
		t.Fatalf("non-fresh handle exposed create generation %d", generation)
	}
}

func TestCreatedSnapshotGenerationIsSingleUseAndMutationBound(t *testing.T) {
	h := &Handle{}
	markCreatedDurable(h, true, true)
	if generation, ok := h.takeCreatedDirectSnapshot(); !ok || generation != 0 {
		t.Fatalf("created snapshot generation=%d ready=%t", generation, ok)
	}
	if _, ok := h.takeCreatedDirectSnapshot(); ok {
		t.Fatal("created snapshot proof was reusable")
	}
	markCreatedDurable(h, true, true)
	h.markDirty()
	if generation, ok := h.takeCreatedDirectSnapshot(); ok {
		t.Fatalf("write did not invalidate created generation %d", generation)
	}
}
