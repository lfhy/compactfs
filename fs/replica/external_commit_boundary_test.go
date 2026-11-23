package replica

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// This exercises the actual core -> scoped replica -> weighted Raft -> Bolt
// path. The injected error represents a later native Sync failure; the chunk
// backend is in memory, so this is not a physical payload durability test.
func TestExternalCommitReportsPostPublicationSyncFailure(t *testing.T) {
	node := newWeightedDurabilityNode(t)
	scoped, err := meta.Scope(node.engine, "team")
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(t.Context(), scoped)
	if err != nil {
		t.Fatal(err)
	}
	chunks := &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, MaxAttempts: 1}
	storage, err := core.New(core.Config{
		Namespace: namespace, Chunks: chunks, ChunkSize: 1024,
		Workers: 1, WriteQueue: 2, Read: &core.ReadConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := storage.Close(); err != nil {
			t.Error(err)
		}
	})
	file, err := storage.CreateFile(t.Context(), 1, "external", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	current, err := namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("p"), 1024)
	ref, err := chunks.Put(t.Context(), payload)
	if err != nil {
		t.Fatal(err)
	}
	// Pre-drain and the replicated Apply succeed; only the subsequent explicit
	// metadata Sync fails. A read Barrier must not silently replace that Sync.
	node.base.syncs.Store(0)
	node.base.enqueue(weightedSyncStep{}, weightedSyncStep{}, weightedSyncStep{err: errWeightedDurabilitySync})
	var admissions atomic.Int32
	_, err = file.CommitExternalBeforeAdmitted(t.Context(), core.ExternalVersion(current), int64(len(payload)),
		[]core.ExternalChunk{{Index: 0, Ref: ref}}, time.Now().Add(time.Minute),
		func(context.Context) error { admissions.Add(1); return nil })
	if !errors.Is(err, errWeightedDurabilitySync) {
		t.Fatalf("external commit error=%v want post-publication Sync failure", err)
	}
	if got := admissions.Load(); got != 1 {
		t.Fatalf("admission checks=%d want=1", got)
	}
	if got := node.base.syncs.Load(); got != 3 {
		t.Fatalf("native Sync calls=%d want pre-drain, Apply and post-publication", got)
	}
	// The returned error is not evidence that publication was rolled back:
	// Apply committed before the failing barrier, so callers must treat this as
	// an uncertain outcome and inspect the version before retrying.
	committed, err := namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	if committed.Size != int64(len(payload)) || len(committed.Chunks) != 1 || committed.Chunks[0] != ref {
		t.Fatalf("published entry after later Sync failure=%+v", committed)
	}
}
