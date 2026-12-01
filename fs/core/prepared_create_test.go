package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type preparedCreateEngine struct {
	meta.Engine
	mu         sync.Mutex
	prepareErr error
}

func (e *preparedCreateEngine) PrepareReplication(ctx context.Context, fn func(meta.Tx) error) ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.prepareErr != nil {
		return nil, e.prepareErr
	}
	return meta.PrepareReplication(ctx, e.Engine, fn)
}

func newPreparedCreateFixture(t *testing.T) (*FileSystem, *preparedCreateEngine) {
	t.Helper()
	root := t.TempDir()
	logEngine, err := meta.OpenLog(filepath.Join(root, "prepared-create.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	engine := &preparedCreateEngine{Engine: logEngine}
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	fs, err := New(Config{
		Namespace: ns,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 2, Read: &ReadConfig{Workers: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = fs.Close()
		_ = logEngine.Close()
	})
	return fs, engine
}

func TestPreparedCreatePublishesQuotaAndHandleOnlyAfterRange(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFile(t.Context(), 1, "prepared", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Inode() == 0 || len(plan.Payload()) == 0 {
		t.Fatalf("inode=%d payload=%d", plan.Inode(), len(plan.Payload()))
	}
	if _, err := fs.Lookup(t.Context(), 1, "prepared"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("prepare published name: %v", err)
	}
	if err := plan.Bind(5); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 5, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Lookup(t.Context(), 1, "prepared"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("native apply published RAM before Publish: %v", err)
	}
	file, err := plan.Publish(5)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := fs.Lookup(t.Context(), 1, "prepared")
	if err != nil || entry.Inode != plan.Inode() || entry.Size != 4096 {
		t.Fatalf("published entry=%+v err=%v", entry, err)
	}
	if file.Inode() != plan.Inode() {
		t.Fatalf("handle inode=%d want=%d", file.Inode(), plan.Inode())
	}
	if _, err := plan.Publish(5); !errors.Is(err, meta.ErrPreparedModificationConsumed) {
		t.Fatalf("second publish error=%v", err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateAbortLeavesNoNameQuotaOrGate(t *testing.T) {
	fs, _ := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFile(t.Context(), 1, "aborted", 2048)
	if err != nil {
		t.Fatal(err)
	}
	plan.Abort()
	if _, err := fs.Lookup(t.Context(), 1, "aborted"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("abort published name: %v", err)
	}
	file, err := fs.CreateFile(t.Context(), 1, "after", 2048)
	if err != nil {
		t.Fatal(err)
	}
	if file.Inode() == 0 {
		t.Fatal("create after abort returned no inode")
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreatePublishBeforeBindKeepsPlanUsable(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	plan, err := fs.PrepareCreateFile(t.Context(), 1, "bind-after-check", 1024)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.Publish(7); !errors.Is(err, meta.ErrPreparedModificationUnbound) {
		t.Fatalf("Publish before Bind error=%v", err)
	}
	if err := plan.Bind(7); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 7, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	file, err := plan.Publish(7)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Lookup(t.Context(), 1, "bind-after-check"); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateQuotaRollbackAfterPayloadFailure(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	engine.mu.Lock()
	engine.prepareErr = errors.New("payload failure after quota admission")
	engine.mu.Unlock()
	if plan, err := fs.PrepareCreateFile(t.Context(), 1, "quota-failure", 4096); err == nil || plan != nil {
		t.Fatalf("failed prepare plan=%v err=%v", plan, err)
	}
	if got := fs.quota.UsageBytes(); got != 0 {
		t.Fatalf("failed prepare leaked quota: %d", got)
	}
	engine.mu.Lock()
	engine.prepareErr = nil
	engine.mu.Unlock()
	file, err := fs.CreateFile(t.Context(), 1, "after-quota-failure", 2048)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestPreparedCreateSequenceMismatchConservativelyKeepsQuota(t *testing.T) {
	fs, engine := newPreparedCreateFixture(t)
	before := fs.Namespace().Snapshot().NextInode
	plan, err := fs.PrepareCreateFile(t.Context(), 1, "mismatch-quota", 4096)
	if err != nil {
		t.Fatal(err)
	}
	inode := plan.Inode()
	if err := plan.Bind(9); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), engine.Engine, "namespace", 9, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	if _, err := plan.Publish(8); !errors.Is(err, meta.ErrPreparedModificationSequence) {
		t.Fatalf("mismatched Publish error=%v", err)
	}
	if got := fs.quota.UsageBytes(); got != 4096 {
		t.Fatalf("uncertain create quota=%d want=4096", got)
	}
	if got := fs.Namespace().Snapshot().NextInode; got != before+1 {
		t.Fatalf("uncertain create did not skip inode %d: next=%d", inode, got)
	}
	if _, err := fs.CreateFile(t.Context(), 1, "after-mismatch", 1); !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
		t.Fatalf("create after mismatched sequence error=%v", err)
	}
}
