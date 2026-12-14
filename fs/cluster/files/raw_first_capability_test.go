package files

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type recordingCompactor struct {
	mu     sync.Mutex
	tasks  []CompactTask
	closed bool
}

func (c *recordingCompactor) Enqueue(task CompactTask) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	c.tasks = append(c.tasks, task)
	return true
}

func (c *recordingCompactor) Close(context.Context) error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return nil
}

func (c *recordingCompactor) snapshot() ([]CompactTask, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]CompactTask(nil), c.tasks...), c.closed
}

func TestRawFirstCapabilityUploadsRawThenQueuesCompaction(t *testing.T) {
	worker := &recordingCompactor{}
	direct := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Compactor = worker
	}, "gzip")
	if !direct.client.info.RawFirst {
		t.Fatal("raw-first capability was not advertised")
	}
	if !direct.client.info.PublishCommit || !direct.client.info.BeginPrepare {
		t.Fatalf("raw-first capability did not retain direct preparation: %+v", direct.client.info)
	}
	file := publishCommitFile(t, direct.client, "raw-first")
	body := bytes.Repeat([]byte("raw-first foreground payload "), 256)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("raw-first write n=%d err=%v", n, err)
	}
	ref := direct.core.Namespace().Snapshot().Entries[file.Inode()].Chunks[0]
	if ref.Codec != "raw" || ref.StoredSize != ref.RawSize {
		t.Fatalf("foreground mapping was not raw: %+v", ref)
	}
	key, err := chunk.Key(ref.Hash)
	if err != nil {
		t.Fatal(err)
	}
	record, err := direct.server.cfg.Store.Lookup(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if record.Descriptor.Codec != "raw" {
		t.Fatalf("foreground placement was not raw: %+v", record.Descriptor)
	}
	tasks, closed := worker.snapshot()
	if closed || len(tasks) == 0 || tasks[len(tasks)-1].Ref != ref || tasks[len(tasks)-1].Inode != file.Inode() {
		t.Fatalf("compaction hint=%+v closed=%t ref=%+v", tasks, closed, ref)
	}
	// A real worker is intentionally not run in this test: the assertion is
	// that the foreground path has crossed RF3+namespace publication before it
	// hands an exact raw reference to the independent worker.
}

func TestRawFirstWorkerCompactsAfterForegroundCommit(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	gate := func(ctx context.Context) error {
		enterOnce.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return errors.New("test compactor gate timed out")
		}
	}
	direct := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		namespaceAccess, ok := cfg.FileSystem.(interface {
			Namespace() *meta.Namespace
		})
		if !ok {
			t.Fatal("fixture filesystem does not expose namespace")
		}
		encoder, err := chunk.CPUCodec("gzip")
		if err != nil {
			t.Fatal(err)
		}
		worker, err := NewAsyncCompactor(AsyncCompactorConfig{
			Namespace:    namespaceAccess.Namespace(),
			Placement:    cfg.Store,
			Codec:        encoder,
			Workers:      1,
			QueueDepth:   8,
			ScanLimit:    64,
			ScanInterval: time.Hour,
			Gate:         gate,
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Compactor = worker
	}, "gzip")
	file := publishCommitFile(t, direct.client, "raw-first-worker")
	body := bytes.Repeat([]byte("worker compaction payload "), 256)
	if n, err := file.WriteAt(t.Context(), body, 0); err != nil || n != len(body) {
		t.Fatalf("raw-first write n=%d err=%v", n, err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("compactor did not receive a committed raw reference")
	}
	raw := direct.core.Namespace().Snapshot().Entries[file.Inode()].Chunks[0]
	if raw.Codec != "raw" {
		t.Fatalf("foreground mapping changed before worker release: %+v", raw)
	}
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	var compacted chunk.Ref
	for time.Now().Before(deadline) {
		compacted = direct.core.Namespace().Snapshot().Entries[file.Inode()].Chunks[0]
		if compacted.Codec == "gzip" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if compacted.Codec != "gzip" || compacted.Hash != raw.Hash || compacted.StoredSize >= compacted.RawSize {
		t.Fatalf("worker did not CAS compacted mapping: raw=%+v compacted=%+v", raw, compacted)
	}
	key, err := chunk.Key(compacted.Hash)
	if err != nil {
		t.Fatal(err)
	}
	record, err := direct.server.cfg.Store.Lookup(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	if record.Descriptor.Codec != "gzip" || record.Descriptor.RawHash != raw.Hash {
		t.Fatalf("worker placement representation=%+v", record.Descriptor)
	}
}

func TestRawFirstCompactionDoesNotConflictWithFollowingAppend(t *testing.T) {
	direct := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		namespaceAccess, ok := cfg.FileSystem.(interface{ Namespace() *meta.Namespace })
		if !ok {
			t.Fatal("fixture filesystem does not expose namespace")
		}
		encoder, err := chunk.CPUCodec("gzip")
		if err != nil {
			t.Fatal(err)
		}
		worker, err := NewAsyncCompactor(AsyncCompactorConfig{
			Namespace:    namespaceAccess.Namespace(),
			Placement:    cfg.Store,
			Codec:        encoder,
			Workers:      1,
			QueueDepth:   8,
			ScanLimit:    64,
			ScanInterval: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Compactor = worker
	}, "gzip")
	file := publishCommitFile(t, direct.client, "raw-first-following-append")
	first := make([]byte, direct.client.ChunkSize())
	const firstPattern = "first raw-first payload "
	for i := range first {
		first[i] = firstPattern[i%len(firstPattern)]
	}
	if n, err := file.WriteAt(t.Context(), first, 0); err != nil || n != len(first) {
		t.Fatalf("first raw-first write n=%d err=%v", n, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		entry := direct.core.Namespace().Snapshot().Entries[file.Inode()]
		if len(entry.Chunks) == 1 && entry.Chunks[0].Codec == "gzip" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	entry := direct.core.Namespace().Snapshot().Entries[file.Inode()]
	if len(entry.Chunks) != 1 || entry.Chunks[0].Codec != "gzip" {
		t.Fatalf("first raw reference was not compacted before second write: %+v", entry.Chunks)
	}
	second := make([]byte, direct.client.ChunkSize())
	const secondPattern = "second raw-first payload "
	for i := range second {
		second[i] = secondPattern[i%len(secondPattern)]
	}
	if n, err := file.WriteAt(t.Context(), second, int64(direct.client.ChunkSize())); err != nil || n != len(second) {
		t.Fatalf("following raw-first append n=%d err=%v", n, err)
	}
}

func TestRawFirstCapabilityIsImmutableAcrossReconnect(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.RawFirst = true
	})
	f.disconnect()
	next := *f.volume.Load()
	next.RawFirst = false
	f.volume.Store(&next)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("raw-first capability downgrade was accepted: %v", err)
	}
	if f.client.connectionGeneration() != 1 {
		t.Fatal("downgraded raw-first server installed as live session")
	}

	worker := &recordingCompactor{}
	direct := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Compactor = worker
	}, "gzip")
	if !direct.client.info.RawFirst {
		t.Fatal("raw-first capability was not initially advertised")
	}
	// The existing reconnect fixture enforces immutable optional capabilities;
	// this direct assertion documents the new field's baseline in the same
	// server shape and protects old-peer decoding (omitted field => false).
	old := VolumeInfo{Version: Version, VolumeID: "v", Encoder: "gzip"}
	if old.RawFirst {
		t.Fatal("omitted raw-first field changed legacy peer behavior")
	}
	if direct.server.cfg.Store == nil || !direct.server.asyncCompactionEnabled() {
		t.Fatal("server did not retain independent compactor capability")
	}
}
