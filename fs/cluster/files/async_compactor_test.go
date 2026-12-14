package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

type compactorNamespaceStub struct {
	mu        sync.Mutex
	data      meta.Snapshot
	snapshots atomic.Uint64
}

func (n *compactorNamespaceStub) Snapshot() meta.Snapshot {
	n.snapshots.Add(1)
	n.mu.Lock()
	defer n.mu.Unlock()
	copy := meta.Snapshot{Version: n.data.Version, NextInode: n.data.NextInode, Entries: make(map[uint64]meta.Entry, len(n.data.Entries))}
	for inode, entry := range n.data.Entries {
		entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
		copy.Entries[inode] = entry
	}
	return copy
}

func (n *compactorNamespaceStub) GetChunk(inode uint64, index int) (meta.Entry, chunk.Ref, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.data.Entries[inode]
	if !ok {
		return meta.Entry{}, chunk.Ref{}, meta.ErrNotFound
	}
	entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
	if index < 0 || index >= len(entry.Chunks) {
		return entry, chunk.Ref{}, nil
	}
	return entry, entry.Chunks[index], nil
}

func (n *compactorNamespaceStub) ReplaceChunk(_ context.Context, inode uint64, index int, expected, replacement chunk.Ref) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	entry, ok := n.data.Entries[inode]
	if !ok {
		return false, meta.ErrNotFound
	}
	if index < 0 || index >= len(entry.Chunks) || entry.Chunks[index] != expected {
		return false, nil
	}
	entry.Chunks[index] = replacement
	n.data.Entries[inode] = entry
	return true, nil
}

type compactorPlacementStub struct {
	mu          sync.Mutex
	namespaceID string
	record      clusterstore.Record
	payload     []byte
	failures    int
	replaces    int
}

func (p *compactorPlacementStub) NamespaceID() string { return p.namespaceID }

func (p *compactorPlacementStub) Lookup(context.Context, string) (clusterstore.Record, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.record, nil
}

func (p *compactorPlacementStub) Get(context.Context, string) (io.ReadCloser, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return io.NopCloser(bytes.NewReader(append([]byte(nil), p.payload...))), nil
}

func (p *compactorPlacementStub) ReplaceRepresentation(_ context.Context, _ string, expected clusterstore.Record, descriptor clusterdata.Descriptor, encoded io.Reader) (clusterstore.Record, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.record.Reference() != expected.Reference() {
		return clusterstore.Record{}, clusterstore.ErrPlacementChanged
	}
	if p.failures > 0 {
		p.failures--
		return clusterstore.Record{}, errors.New("temporary replacement failure")
	}
	payload, err := io.ReadAll(encoded)
	if err != nil {
		return clusterstore.Record{}, err
	}
	p.record.Descriptor = descriptor
	p.payload = payload
	p.replaces++
	return p.record, nil
}

func newCompactorStubs(t *testing.T, raw []byte) (*compactorNamespaceStub, *compactorPlacementStub, CompactTask) {
	t.Helper()
	namespaceID := "compact-test"
	hash := chunk.Hash(raw)
	volumeID := chunk.Hash([]byte("volume"))
	descriptor, err := clusterdata.NewScopedDescriptor(namespaceID, hash, int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	ref := chunk.Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: int64(len(raw)), Codec: "raw", DataVolumeID: volumeID, EncodedHash: descriptor.EncodedHash}
	namespace := &compactorNamespaceStub{data: meta.Snapshot{Entries: map[uint64]meta.Entry{9: {Inode: 9, Chunks: []chunk.Ref{ref}}}}}
	placement := &compactorPlacementStub{namespaceID: namespaceID, record: clusterstore.Record{Version: 1, DataVolumeID: volumeID, Descriptor: descriptor}, payload: append([]byte(nil), raw...)}
	return namespace, placement, CompactTask{Inode: 9, Index: 0, Ref: ref}
}

func waitForCompacted(t *testing.T, namespace *compactorNamespaceStub, placement *compactorPlacementStub) chunk.Ref {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, ref, err := namespace.GetChunk(9, 0)
		if err == nil && ref.Codec != "raw" {
			placement.mu.Lock()
			compact := placement.record.Reference()
			placement.mu.Unlock()
			if compact.Codec == ref.Codec {
				return ref
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	_, ref, _ := namespace.GetChunk(9, 0)
	t.Fatalf("compaction did not complete: ref=%+v", ref)
	return chunk.Ref{}
}

func TestAsyncCompactorRawFirstAndRetries(t *testing.T) {
	raw := bytes.Repeat([]byte("remote raw first "), 256)
	namespace, placement, task := newCompactorStubs(t, raw)
	placement.failures = 2
	compactor, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace: namespace, Placement: placement, Codec: testGzipCodec(t),
		Workers: 1, QueueDepth: 4, ScanInterval: time.Hour, RetryDelay: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = compactor.Close(context.Background()) }()
	if !compactor.Enqueue(task) {
		t.Fatal("raw task was not admitted")
	}
	ref := waitForCompacted(t, namespace, placement)
	if ref.Codec != "gzip" || ref.StoredSize >= ref.RawSize {
		t.Fatalf("unexpected compacted ref=%+v", ref)
	}
	placement.mu.Lock()
	if placement.replaces != 1 || placement.failures != 0 {
		t.Fatalf("replacement retries=%d remaining failures=%d", placement.replaces, placement.failures)
	}
	encoded := append([]byte(nil), placement.payload...)
	placement.mu.Unlock()
	decoded, err := chunk.DecodeVerified(context.Background(), ref, encoded)
	if err != nil || !bytes.Equal(decoded, raw) {
		t.Fatalf("compacted payload failed verification: err=%v", err)
	}
	stats := compactor.Stats()
	if stats.Attempts < 3 || stats.Completed < 1 || stats.Failures != 0 || stats.Enqueued < 1 {
		t.Fatalf("unexpected compactor stats: %+v", stats)
	}
}

func TestAsyncCompactorWaitsForQuietPeriod(t *testing.T) {
	raw := bytes.Repeat([]byte("quiet raw-first "), 256)
	namespace, placement, task := newCompactorStubs(t, raw)
	entered := make(chan struct{})
	var enterOnce sync.Once
	compactor, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace: namespace, Placement: placement, Codec: testGzipCodec(t),
		Workers: 1, QueueDepth: 4, ScanInterval: time.Hour,
		QuietPeriod: time.Second,
		Gate: func(context.Context) error {
			enterOnce.Do(func() { close(entered) })
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = compactor.Close(context.Background()) }()
	if !compactor.Enqueue(task) {
		t.Fatal("quiet-period task was not admitted")
	}
	select {
	case <-entered:
		t.Fatal("compaction started during the foreground quiet period")
	case <-time.After(20 * time.Millisecond):
	}
	compactor.mu.Lock()
	compactor.quietPeriod = 0
	compactor.mu.Unlock()
	if ref := waitForCompacted(t, namespace, placement); ref.Codec != "gzip" {
		t.Fatalf("unexpected compacted ref=%+v", ref)
	}
}

func TestAsyncCompactorSkipsPeriodicSnapshotWhileWorkPending(t *testing.T) {
	raw := bytes.Repeat([]byte("pending snapshot raw-first "), 256)
	namespace, placement, _ := newCompactorStubs(t, raw)
	entered := make(chan struct{})
	release := make(chan struct{})
	var enterOnce sync.Once
	compactor, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace: namespace, Placement: placement, Codec: testGzipCodec(t),
		Workers: 1, QueueDepth: 4, ScanInterval: 5 * time.Millisecond,
		QuietPeriod: time.Millisecond,
		Gate: func(ctx context.Context) error {
			enterOnce.Do(func() { close(entered) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = compactor.Close(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("compactor did not enter the pending task")
	}
	initial := namespace.snapshots.Load()
	time.Sleep(40 * time.Millisecond)
	if got := namespace.snapshots.Load(); got != initial {
		t.Fatalf("periodic scanner took a snapshot with pending work: before=%d after=%d", initial, got)
	}
	close(release)
	ref := waitForCompacted(t, namespace, placement)
	if ref.Codec != "gzip" {
		t.Fatalf("pending task did not complete after scan deferral: %+v", ref)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && namespace.snapshots.Load() <= initial {
		time.Sleep(time.Millisecond)
	}
	if got := namespace.snapshots.Load(); got <= initial {
		t.Fatal("periodic scanner did not resume after pending work drained")
	}
}

func TestAsyncCompactorStartupScanFindsRawReference(t *testing.T) {
	raw := bytes.Repeat([]byte("startup scan "), 256)
	namespace, placement, task := newCompactorStubs(t, raw)
	compactor, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace: namespace, Placement: placement, Codec: testGzipCodec(t),
		Workers: 1, QueueDepth: 1, ScanInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = compactor.Close(context.Background()) }()
	if queued, err := compactor.ScanOnce(context.Background()); err != nil {
		t.Fatalf("restart scan queued=%d err=%v", queued, err)
	}
	ref := waitForCompacted(t, namespace, placement)
	if ref.Hash != task.Ref.Hash || ref.Codec != "gzip" {
		t.Fatalf("startup scan changed content identity: %+v", ref)
	}
}

func TestAsyncCompactorLeavesConcurrentNamespaceWriterUntouched(t *testing.T) {
	raw := bytes.Repeat([]byte("writer wins "), 256)
	namespace, placement, task := newCompactorStubs(t, raw)
	other := append([]byte(nil), raw...)
	other[0] = 'W'
	otherHash := chunk.Hash(other)
	namespace.mu.Lock()
	namespace.data.Entries[9].Chunks[0] = chunk.Ref{Hash: otherHash, RawSize: int64(len(other)), StoredSize: int64(len(other)), Codec: "raw", DataVolumeID: task.Ref.DataVolumeID}
	namespace.mu.Unlock()
	compactor, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace: namespace, Placement: placement, Codec: testGzipCodec(t),
		Workers: 1, QueueDepth: 4, ScanInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = compactor.Close(context.Background()) }()
	if !compactor.Enqueue(task) {
		t.Fatal("stale task was not admitted")
	}
	time.Sleep(20 * time.Millisecond)
	_, got, err := namespace.GetChunk(9, 0)
	if err != nil || got.Hash != otherHash || got.Codec != "raw" {
		t.Fatalf("concurrent writer reference changed: %+v err=%v", got, err)
	}
}

func testGzipCodec(t *testing.T) codec.Codec {
	t.Helper()
	gzip, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	return gzip
}
