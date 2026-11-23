package replica

import (
	"bytes"
	"context"
	"encoding/binary"
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	corefs "github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkExternalCommitBarrier exercises the production core external-commit
// path through scope, replica.Engine, weighted Authority/Raft and a real
// BoltEngine Sync. It reports each operation's latency and native bbolt Sync
// count so a duplicated post-commit metadata barrier is visible instead of
// being inferred from an in-memory fake.
func BenchmarkExternalCommitBarrier(b *testing.B) {
	node := newWeightedDurabilityNode(b)
	scoped, err := meta.Scope(node.engine, "team")
	if err != nil {
		b.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(context.Background(), scoped)
	if err != nil {
		b.Fatal(err)
	}
	chunks := &chunk.Store{
		Backend:     backend.NewMemory(),
		Codec:       codec.Raw{},
		MaxAttempts: 1,
	}
	storage, err := corefs.New(corefs.Config{
		Namespace:  namespace,
		Chunks:     chunks,
		ChunkSize:  1024,
		Workers:    1,
		WriteQueue: 2,
		Read:       &corefs.ReadConfig{},
	})
	if err != nil {
		b.Fatal(err)
	}
	storageClosed := false
	defer func() {
		if !storageClosed {
			if err := storage.Close(); err != nil {
				b.Error(err)
			}
		}
	}()
	file, err := storage.CreateFile(context.Background(), 1, "external-benchmark", 0)
	if err != nil {
		b.Fatal(err)
	}
	fileClosed := false
	defer func() {
		if !fileClosed {
			if err := file.Close(context.Background()); err != nil {
				b.Error(err)
			}
		}
	}()
	current, err := storage.GetAttr(context.Background(), file.Inode())
	if err != nil {
		b.Fatal(err)
	}
	payload := bytes.Repeat([]byte("b"), 256)
	refs := make([]chunk.Ref, b.N)
	for i := range refs {
		binary.BigEndian.PutUint64(payload, uint64(i))
		refs[i], err = chunks.Put(context.Background(), payload)
		if err != nil {
			b.Fatal(err)
		}
	}
	var syncsBefore atomic.Uint64
	syncsBefore.Store(uint64(node.base.syncs.Load()))
	latencies := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		b.StartTimer()
		started := time.Now()
		entry, err := file.CommitExternalBeforeAdmitted(
			context.Background(),
			corefs.ExternalVersion(current),
			int64(len(payload)),
			[]corefs.ExternalChunk{{Index: 0, Ref: refs[i]}},
			time.Now().Add(time.Minute),
			func(context.Context) error { return nil },
		)
		latencies = append(latencies, time.Since(started))
		b.StopTimer()
		if err != nil {
			b.Fatalf("commit %d: %v", i, err)
		}
		if entry.Size != int64(len(payload)) || len(entry.Chunks) != 1 || entry.Chunks[0] != refs[i] {
			b.Fatalf("commit %d returned wrong entry: %+v", i, entry)
		}
		current = entry
	}
	b.StopTimer()
	result, errno := file.Read(context.Background(), make([]byte, len(payload)), 0)
	if errno != 0 {
		b.Fatalf("read final committed payload: %v", errno)
	}
	got, errno := result.Bytes(nil)
	if errno != 0 {
		result.Done()
		b.Fatalf("materialize final committed payload: %v", errno)
	}
	result.Done()
	if !bytes.Equal(got, payload) {
		b.Fatal("final committed payload differs")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p float64) time.Duration {
		if len(latencies) == 0 {
			return 0
		}
		index := int(float64(len(latencies)-1) * p)
		return latencies[index]
	}
	b.ReportMetric(float64(percentile(0.50).Microseconds()), "p50-us")
	b.ReportMetric(float64(percentile(0.95).Microseconds()), "p95-us")
	b.ReportMetric(float64(percentile(0.99).Microseconds()), "p99-us")
	if b.N > 0 {
		syncs := node.base.syncs.Load() - int32(syncsBefore.Load())
		b.ReportMetric(float64(syncs)/float64(b.N), "bolt-sync/op")
	}
	// The benchmark must leave a readable, close-reopenable Bolt database.
	inode := file.Inode()
	if err := file.Close(context.Background()); err != nil {
		b.Fatal(err)
	}
	fileClosed = true
	if err := storage.Close(); err != nil {
		b.Fatal(err)
	}
	storageClosed = true
	if err := node.Close(); err != nil {
		b.Fatal(err)
	}
	reopened, err := meta.OpenBolt(filepath.Join(node.root, "namespace.db"), meta.BoltOptions{
		SyncPolicy:   meta.SyncInterval,
		SyncInterval: time.Hour,
	})
	if err != nil {
		b.Fatal(err)
	}
	reopenedScope, err := meta.Scope(reopened, "team")
	if err != nil {
		_ = reopened.Close()
		b.Fatal(err)
	}
	reopenedNamespace, err := meta.OpenNamespace(context.Background(), reopenedScope)
	if err != nil {
		_ = reopened.Close()
		b.Fatal(err)
	}
	persisted, err := reopenedNamespace.Get(inode)
	if err != nil {
		_ = reopened.Close()
		b.Fatal(err)
	}
	if persisted.Size != int64(len(payload)) || len(persisted.Chunks) != 1 || persisted.Chunks[0] != current.Chunks[0] {
		_ = reopened.Close()
		b.Fatalf("reopened database lost committed version: %+v", persisted)
	}
	if err := reopened.Close(); err != nil {
		b.Fatal(err)
	}
}
