package core

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type panickingCommitEngine struct{ meta.Engine }

func (panickingCommitEngine) DurableReplicatedCommit() bool { panic("injected durable commit panic") }

func (e panickingCommitEngine) PrepareReplication(ctx context.Context, fn func(meta.Tx) error) ([]byte, error) {
	return meta.PrepareReplication(ctx, e.Engine, fn)
}

func openPanickingBatchFixture(t *testing.T) (*FileSystem, *meta.Namespace, *meta.LogEngine) {
	t.Helper()
	root := t.TempDir()
	logEngine, err := meta.OpenLog(filepath.Join(root, "panic-create.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(context.Background(), panickingCommitEngine{Engine: logEngine})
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
	return fs, ns, logEngine
}

// A panic in the injected durability hook runs after the namespace image is
// published. Both outer barriers must be released and the namespace must stay
// fail-closed; otherwise every later topology/quota reader waits forever.
func TestPreparedCreateFileBatchPublishPanicReleasesGatesAndPoisonsNamespace(t *testing.T) {
	fs, ns, logEngine := openPanickingBatchFixture(t)
	plan, err := fs.PrepareCreateFileBatch(t.Context(), 1, []CreateFileBatchItem{
		{Name: "panic-a", Size: 1024},
		{Name: "panic-b", Size: 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := plan.Bind(21); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), logEngine, "namespace", 21, plan.Payload()); err != nil {
		t.Fatal(err)
	}
	files, err := plan.Publish(21)
	if err == nil || !strings.Contains(err.Error(), "injected durable commit panic") || files != nil {
		t.Fatalf("publish panic error=%v files=%v", err, files)
	}
	if !ns.RecoveryRequired() {
		t.Fatal("panic publication did not enter namespace recovery")
	}
	if got := fs.quota.UsageBytes(); got != 1024 {
		t.Fatalf("panic quota=%d want=1024 conserved", got)
	}
	done := make(chan struct{})
	go func() {
		fs.topologyMu.Lock()
		fs.topologyMu.Unlock()
		fs.quotaSync.Lock()
		fs.quotaSync.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("topology or quota barrier remained locked after publish panic")
	}
	plan.Abort()
	plan.FailClosed()
}
