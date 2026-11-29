package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type generationSyncEngine struct {
	meta.Engine
	syncs    atomic.Int64
	failNext atomic.Bool
}

type durableGenerationEngine struct{ *generationSyncEngine }

func (*durableGenerationEngine) DurableReplicatedCommit() bool { return true }

func (e *generationSyncEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	if e.failNext.Swap(false) {
		return errors.New("injected metadata sync failure")
	}
	return e.Engine.(meta.Syncer).Sync(ctx)
}

func newGenerationFixture(t *testing.T) (*FileSystem, *generationSyncEngine) {
	return newGenerationFixtureWithEngine(t, false)
}

func newGenerationFixtureWithEngine(t *testing.T, durable bool) (*FileSystem, *generationSyncEngine) {
	t.Helper()
	root := t.TempDir()
	logEngine, err := meta.OpenLog(filepath.Join(root, "metadata.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	base := &generationSyncEngine{Engine: logEngine}
	var engine meta.Engine = base
	if durable {
		engine = &durableGenerationEngine{generationSyncEngine: base}
	}
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace: ns,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &ReadConfig{Workers: 1},
	})
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := filesystem.Close(); err != nil {
			t.Error(err)
		}
		if err := logEngine.Close(); err != nil {
			t.Error(err)
		}
	})
	return filesystem, base
}

func TestCreateFileReusesDurableReplicatedGeneration(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixtureWithEngine(t, true)
	file, err := filesystem.CreateFile(ctx, 1, "durable-create", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close durable create: %v", err)
		}
	}()
	afterCreate := engine.syncs.Load()
	if _, err := file.ExternalSnapshot(ctx); err != nil {
		t.Fatalf("external snapshot after durable create: %v", err)
	}
	if got := engine.syncs.Load(); got != afterCreate {
		t.Fatalf("first external snapshot repeated durable create barrier: before=%d after=%d", afterCreate, got)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatalf("sync after external snapshot: %v", err)
	}
	if got := engine.syncs.Load(); got != afterCreate {
		t.Fatalf("sync repeated durable create barrier: before=%d after=%d", afterCreate, got)
	}
}

func TestCreateFileDurableGenerationInvalidatesAfterWrite(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixtureWithEngine(t, true)
	file, err := filesystem.CreateFile(ctx, 1, "durable-create-write", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close durable create write: %v", err)
		}
	}()
	if _, err := file.WriteAt(ctx, []byte("new bytes"), 0); err != nil {
		t.Fatal(err)
	}
	before := engine.syncs.Load()
	if _, err := file.ExternalSnapshot(ctx); err != nil {
		t.Fatalf("external snapshot after write: %v", err)
	}
	if got := engine.syncs.Load(); got != before+1 {
		t.Fatalf("external snapshot after write did not re-establish barrier: before=%d after=%d", before, got)
	}
}

func TestDirectExternalSnapshotProofAvoidsOnlyDuplicatePreDrain(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "direct-proof", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close direct proof: %v", err)
		}
	}()
	before, version, err := file.ExternalSnapshotForDirectWithVersion(ctx)
	if err != nil {
		t.Fatalf("direct snapshot: %v", err)
	}
	if version != ExternalVersion(before) {
		t.Fatalf("direct snapshot version=%q does not match entry version=%q", version, ExternalVersion(before))
	}
	snapshotSyncs := engine.syncs.Load()
	body := []byte("direct publish")
	ref, err := filesystem.chunks.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.CommitExternalDirectBeforeAdmitted(ctx, version, int64(len(body)), []ExternalChunk{{Index: 0, Ref: ref}}, time.Time{}, nil); err != nil {
		t.Fatalf("direct external commit: %v", err)
	}
	if got := engine.syncs.Load(); got != snapshotSyncs+1 {
		t.Fatalf("direct commit repeated the pre-drain: snapshot=%d after=%d", snapshotSyncs, got)
	}
}

func TestGenericExternalCommitKeepsIndependentPreDrain(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "generic-proof", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close generic proof: %v", err)
		}
	}()
	before, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshotSyncs := engine.syncs.Load()
	body := []byte("generic publish")
	ref, err := filesystem.chunks.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.CommitExternal(ctx, ExternalVersion(before), int64(len(body)), []ExternalChunk{{Index: 0, Ref: ref}}); err != nil {
		t.Fatalf("generic external commit: %v", err)
	}
	if got := engine.syncs.Load(); got != snapshotSyncs+2 {
		t.Fatalf("generic commit did not retain independent pre-drain and post barrier: snapshot=%d after=%d", snapshotSyncs, got)
	}
}

func TestDirectExternalSnapshotProofMismatchFallsBackAndConsumes(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "direct-proof-mismatch", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(ctx); err != nil {
			t.Errorf("close direct proof mismatch: %v", err)
		}
	}()
	before, err := file.ExternalSnapshotForDirect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshotSyncs := engine.syncs.Load()
	body := []byte("mismatch")
	ref, err := filesystem.chunks.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.CommitExternalDirectBeforeAdmitted(ctx, "wrong-version", int64(len(body)), []ExternalChunk{{Index: 0, Ref: ref}}, time.Time{}, nil); err == nil {
		t.Fatal("mismatched direct version was accepted")
	}
	if got := engine.syncs.Load(); got != snapshotSyncs+1 {
		t.Fatalf("mismatched direct commit did not fall back to pre-drain: snapshot=%d after=%d", snapshotSyncs, got)
	}
	if _, err := file.CommitExternalDirectBeforeAdmitted(ctx, ExternalVersion(before), int64(len(body)), []ExternalChunk{{Index: 0, Ref: ref}}, time.Time{}, nil); err != nil {
		t.Fatalf("retry after consumed proof: %v", err)
	}
	if got := engine.syncs.Load(); got != snapshotSyncs+3 {
		t.Fatalf("consumed proof did not require a fresh pre-drain and post barrier: got=%d want=%d", got, snapshotSyncs+3)
	}
}

func TestSyncGenerationAvoidsDuplicateCloseBarrier(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "durable", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	afterSync := engine.syncs.Load()
	if afterSync == 0 {
		t.Fatal("initial Sync did not cross the metadata durability barrier")
	}
	if errno := file.Fsync(ctx); errno != 0 {
		t.Fatalf("Fsync after Sync failed: %v", errno)
	}
	if got := engine.syncs.Load(); got != afterSync {
		t.Fatalf("Fsync repeated an already durable barrier: before=%d after=%d", afterSync, got)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != afterSync {
		t.Fatalf("Close repeated an already durable barrier: before=%d after=%d", afterSync, got)
	}

	reopened, err := filesystem.OpenFile(ctx, 1, "durable")
	if err != nil {
		t.Fatal(err)
	}
	beforeFresh := engine.syncs.Load()
	if err := reopened.Sync(ctx, false); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != beforeFresh+1 {
		t.Fatalf("fresh handle skipped its first sync: before=%d after=%d", beforeFresh, got)
	}
	if err := reopened.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != beforeFresh+2 {
		t.Fatalf("Close did not establish its stronger backend barrier: got=%d want=%d", got, beforeFresh+2)
	}
}

func TestSyncGenerationFsyncAvoidsDuplicateCloseBarrier(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "fsync", 0)
	if err != nil {
		t.Fatal(err)
	}
	filesystem.syncBackend = true
	if _, err := file.WriteAt(ctx, []byte("fsync"), 0); err != nil {
		t.Fatal(err)
	}
	if status := file.h.Fsync(ctx); status != 0 {
		t.Fatalf("Fsync status=%v", status)
	}
	afterFsync := engine.syncs.Load()
	if afterFsync == 0 {
		t.Fatal("Fsync did not cross the metadata durability barrier")
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != afterFsync {
		t.Fatalf("Close repeated an already durable Fsync: before=%d after=%d", afterFsync, got)
	}
}

func TestSyncGenerationWriteAfterSyncRequiresCloseBarrier(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "rewrite", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("new"), 0); err != nil {
		t.Fatal(err)
	}
	beforeClose := engine.syncs.Load()
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != beforeClose+1 {
		t.Fatalf("Close did not sync a post-Sync write: before=%d after=%d", beforeClose, got)
	}
}

func TestSyncGenerationFailedSyncRemainsRetryable(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "retry", 0)
	if err != nil {
		t.Fatal(err)
	}
	engine.failNext.Store(true)
	beforeFailure := engine.syncs.Load()
	if err := file.Sync(ctx, true); err == nil {
		t.Fatal("injected sync failure was not returned")
	}
	if err := file.Close(ctx); err != nil {
		t.Fatalf("Close did not retry failed sync: %v", err)
	}
	if got := engine.syncs.Load(); got != beforeFailure+2 {
		t.Fatalf("failed sync was incorrectly marked durable: sync calls=%d want=%d", got, beforeFailure+2)
	}
}

func TestNamespaceMutationInvalidatesHandleGeneration(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "sidecar", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	before := engine.syncs.Load()
	if err := filesystem.SetXattr(ctx, file.Inode(), "user.sidecar", []byte("value"), 0); err != nil {
		t.Fatal(err)
	}
	if err := filesystem.SyncMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != before+2 {
		t.Fatalf("metadata barrier did not invalidate the handle generation: before=%d after=%d", before, got)
	}
}

func TestRenameInvalidatesHandleGeneration(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "rename-source", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	before := engine.syncs.Load()
	if err := filesystem.Rename(ctx, file.Inode(), 1, "rename-target"); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != before+1 {
		t.Fatalf("rename did not invalidate source handle generation: before=%d after=%d", before, got)
	}
}

func TestRemoveInvalidatesHandleGeneration(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "remove-target", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	before := engine.syncs.Load()
	if err := filesystem.Remove(ctx, file.Inode()); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if got := engine.syncs.Load(); got != before+1 {
		t.Fatalf("remove did not invalidate source handle generation: before=%d after=%d", before, got)
	}
}

func TestSyncGenerationExternalPublishSyncFailureRemainsRetryable(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newGenerationFixture(t)
	file, err := filesystem.CreateFile(ctx, 1, "external", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	before, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("published externally")
	ref, err := filesystem.chunks.Put(ctx, body)
	if err != nil {
		t.Fatal(err)
	}
	engine.failNext.Store(true)
	if _, err := file.CommitExternal(ctx, ExternalVersion(before), int64(len(body)), []ExternalChunk{{Index: 0, Ref: ref}}); err == nil {
		t.Fatal("injected post-publish SyncMetadata failure was not returned")
	}
	beforeClose := engine.syncs.Load()
	if err := file.Close(ctx); err != nil {
		t.Fatalf("Close did not retry failed external durability barrier: %v", err)
	}
	if got := engine.syncs.Load(); got != beforeClose+1 {
		t.Fatalf("Close skipped the failed external barrier retry: before=%d after=%d", beforeClose, got)
	}
}
