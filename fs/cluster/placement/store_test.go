package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

type testNode struct {
	b             *backend.Local
	h             *httptest.Server
	fail          atomic.Bool
	busy          atomic.Int64
	failReceipt   atomic.Bool
	putDelay      atomic.Int64
	puts          atomic.Int64
	transform     atomic.Int64
	failTransform atomic.Bool
}
type topology struct {
	mu      sync.RWMutex
	members []Member
	nodes   map[string]*testNode
	client  *clusterdata.Client
}

func newTopology(t testing.TB, n int) *topology {
	return newTopologyWithImport(t, n, true)
}

type streamingBackend struct {
	backend.Backend
	backend.ImmutablePutter
}

func newTopologyWithImport(t testing.TB, n int, fileImport bool) *topology {
	t.Helper()
	top := &topology{nodes: make(map[string]*testNode)}
	c, err := clusterdata.NewClient(clusterdata.ClientConfig{VerifyReceipt: func(r clusterdata.Receipt) error {
		if r.Signature != "receipt:"+r.NodeID {
			return errors.New("receipt signature invalid")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	top.client = c
	t.Cleanup(c.Close)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("node-%d", i)
		inc := fmt.Sprintf("disk-%d", i)
		b, err := backend.NewLocal(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		node := &testNode{b: b}
		var storage backend.Backend = b
		if !fileImport {
			storage = streamingBackend{Backend: b, ImmutablePutter: b}
		}
		s, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: inc, Backend: storage, StagingDir: t.TempDir(), Transform: func(ctx context.Context, source, target clusterdata.Descriptor, raw []byte) ([]byte, error) {
			node.transform.Add(1)
			encoder, err := chunk.CPUCodec(target.Codec)
			if err != nil {
				return nil, backend.ErrNotSupported
			}
			var encoded bytes.Buffer
			if _, err := encoder.Encode(ctx, raw, &encoded); err != nil {
				return nil, err
			}
			return encoded.Bytes(), nil
		}, Authorize: func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error { return nil }, SignReceipt: func(r clusterdata.Receipt) (string, error) {
			if _, err := b.Stat(context.Background(), clusterdata.ObjectKey(r.Descriptor)); err != nil {
				return "", err
			}
			if node.failReceipt.Load() {
				return "", errors.New("receipt signing failure")
			}
			return "receipt:" + r.NodeID, nil
		}})
		if err != nil {
			t.Fatal(err)
		}
		node.h = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && node.failTransform.Load() {
				http.Error(w, "transform unavailable", http.StatusNotImplemented)
				return
			}
			if r.Method == http.MethodPut {
				node.puts.Add(1)
				time.Sleep(time.Duration(node.putDelay.Load()))
			}
			if node.busy.Load() > 0 {
				node.busy.Add(-1)
				w.Header().Set("Retry-After", "1")
				http.Error(w, clusterdata.ErrBusy.Error(), http.StatusServiceUnavailable)
				return
			}
			if node.fail.Load() {
				http.Error(w, "injected failure", 503)
				return
			}
			s.ServeHTTP(w, r)
		}))
		t.Cleanup(node.h.Close)
		top.nodes[id] = node
		top.members = append(top.members, Member{NodeID: id, StorageIncarnation: inc, Endpoints: []string{node.h.URL}, Healthy: true})
	}
	return top
}
func (top *topology) Members() []Member {
	top.mu.RLock()
	defer top.mu.RUnlock()
	return append([]Member(nil), top.members...)
}
func (top *topology) Open(t testing.TB, path string) *Store {
	t.Helper()
	s, err := Open(Config{Path: path, Nodes: top.Members, Client: top.client})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func readObject(t testing.TB, s *Store, key string) []byte {
	t.Helper()
	r, err := s.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRF3DurableRestartMutableAndDelete(t *testing.T) {
	top := newTopology(t, 5)
	index := filepath.Join(t.TempDir(), "index.db")
	s := top.Open(t, index)
	ctx := context.Background()
	payload := bytes.Repeat([]byte("persist three replicas"), 4096)
	if err := s.PutImmutable(ctx, "chunks/key", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	r, err := s.record(ctx, "chunks/key")
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Replicas) != 3 {
		t.Fatal("wrong replica count")
	}
	count := 0
	for _, node := range top.nodes {
		if _, err := node.b.Stat(ctx, clusterdata.ObjectKey(r.Descriptor)); err == nil {
			count++
		}
	}
	if count != 3 {
		t.Fatalf("physical replicas=%d", count)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = top.Open(t, index)
	defer s.Close()
	if !bytes.Equal(readObject(t, s, "chunks/key"), payload) {
		t.Fatal("restart changed bytes")
	}
	if err := s.PutImmutable(ctx, "chunks/key", bytes.NewReader([]byte("other")), 5); !errors.Is(err, backend.ErrExists) {
		t.Fatalf("immutable overwrite: %v", err)
	}
	newPayload := []byte("replacement metadata payload")
	if err := s.Put(ctx, "chunks/key", bytes.NewReader(newPayload), int64(len(newPayload))); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readObject(t, s, "chunks/key"), newPayload) {
		t.Fatal("mutable index not replaced")
	}
	info, err := s.Stat(ctx, "chunks/key")
	if err != nil || info.Size != int64(len(newPayload)) || info.ETag == "" {
		t.Fatalf("stat=%+v err=%v", info, err)
	}
	objects, err := s.List(ctx, "chunks/")
	if err != nil || len(objects) != 1 || objects[0].Key != "chunks/key" {
		t.Fatalf("list=%+v %v", objects, err)
	}
	if err := s.Delete(ctx, "chunks/key"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, "chunks/key"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("deleted read: %v", err)
	}
	for _, replica := range r.Replicas {
		if _, err := top.nodes[replica.NodeID].b.Stat(ctx, clusterdata.ObjectKey(r.Descriptor)); err != nil {
			t.Fatalf("Delete removed immutable entity: %v", err)
		}
	}
}

func TestReplicaFailureFallbackAndIncarnationFence(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer s.Close()
	ctx := context.Background()
	payload := []byte("verified replica fallback")
	if err := s.PutImmutable(ctx, "key", bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	r, err := s.record(ctx, "key")
	if err != nil {
		t.Fatal(err)
	}
	first := top.nodes[r.Replicas[0].NodeID]
	name := filepath.Join(first.b.Root, filepath.FromSlash(clusterdata.ObjectKey(r.Descriptor)))
	if err := os.WriteFile(name, bytes.Repeat([]byte("x"), len(payload)), 0600); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(readObject(t, s, "key"), payload) {
		t.Fatal("failed fallback from corrupted replica")
	}
	// A registration for a replacement disk must never satisfy an old index.
	top.mu.Lock()
	for i := range top.members {
		top.members[i].StorageIncarnation = "replacement"
	}
	top.mu.Unlock()
	if _, err := s.Get(ctx, "key"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("incarnation bypass: %v", err)
	}
	if _, err := s.Stat(ctx, "key"); err != nil {
		t.Fatalf("lost index on unavailable nodes: %v", err)
	}
}

func TestFailedReceiptDoesNotPublishAndInsufficientNodes(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer s.Close()
	ctx := context.Background()
	payload := []byte("uncommitted orphan")
	top.nodes["node-0"].failReceipt.Store(true)
	if err := s.PutImmutable(ctx, "failed", bytes.NewReader(payload), int64(len(payload))); err == nil {
		t.Fatal("published without all durable receipts")
	}
	if _, err := s.Stat(ctx, "failed"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("failed upload published index: %v", err)
	}
	objects, err := top.nodes["node-0"].b.List(ctx, "clusterdata/v1/objects/")
	if err != nil || len(objects) != 1 {
		t.Fatalf("expected durable orphan: %v %v", objects, err)
	}
	top.mu.Lock()
	top.members[0].Healthy = false
	top.mu.Unlock()
	if err := s.PutImmutable(ctx, "underreplicated", bytes.NewReader(payload), int64(len(payload))); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("silently reduced durability: %v", err)
	}
	if _, err := s.Stat(ctx, "underreplicated"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("published underreplicated index")
	}
}

func TestDeadNodeFailureDoesNotBecomeCallerCancellation(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer s.Close()
	// A closed real HTTP service fails before the two healthy Local services
	// finish. The store cancels their uploads to promptly release resources.
	top.nodes["node-0"].h.Close()
	top.nodes["node-1"].putDelay.Store(int64(5 * time.Millisecond))
	top.nodes["node-2"].putDelay.Store(int64(5 * time.Millisecond))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	payload := []byte("failed RF3 publication")
	err := s.PutImmutable(ctx, "dead-node", bytes.NewReader(payload), int64(len(payload)))
	if err == nil || errors.Is(err, context.Canceled) || ctx.Err() != nil {
		t.Fatalf("replica failure leaked internal cancellation: err=%v caller=%v", err, ctx.Err())
	}
	if _, err := s.Stat(ctx, "dead-node"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("failed replicas published index: %v", err)
	}
}

func TestReadyUsesCurrentRF3PlacementEligibility(t *testing.T) {
	top := newTopology(t, 3)
	store := top.Open(t, filepath.Join(t.TempDir(), "placement.db"))
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Ready(); err != nil {
		t.Fatalf("three healthy nodes were not ready: %v", err)
	}

	top.mu.Lock()
	top.members[0].Healthy = false
	top.mu.Unlock()
	if err := store.Ready(); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("unhealthy member still advertised RF3 readiness: %v", err)
	}

	top.mu.Lock()
	top.members[0].Healthy = true
	top.members[1].Draining = true
	top.mu.Unlock()
	if err := store.Ready(); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("draining member still advertised RF3 readiness: %v", err)
	}

	top.mu.Lock()
	top.members[1].Draining = false
	top.members[2].Capacity = store.cfg.MaxObjectBytes
	top.members[2].FreeBytes = store.cfg.MaxObjectBytes - 1
	top.mu.Unlock()
	if err := store.Ready(); !errors.Is(err, ErrInsufficientNodes) {
		t.Fatalf("member without room for a full object still advertised readiness: %v", err)
	}

	top.mu.Lock()
	top.members[2].FreeBytes = store.cfg.MaxObjectBytes
	top.mu.Unlock()
	if err := store.Ready(); err != nil {
		t.Fatalf("recovered capacity did not restore readiness: %v", err)
	}
}

func TestPlacementDistributionAndConcurrentImmutable(t *testing.T) {
	top := newTopology(t, 6)
	members := top.Members()
	counts := make(map[string]int)
	for i := 0; i < 120; i++ {
		selected, err := Placement(fmt.Sprint(i), members)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range selected {
			counts[m.NodeID]++
		}
	}
	if len(counts) != 6 {
		t.Fatalf("capacity not distributed: %v", counts)
	}
	reversed := append([]Member(nil), members...)
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}
	a, _ := Placement("stable", members)
	b, _ := Placement("stable", reversed)
	for i := range a {
		if a[i].NodeID != b[i].NodeID {
			t.Fatal("placement depends on registry order")
		}
	}
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer s.Close()
	var wg sync.WaitGroup
	out := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload := []byte(fmt.Sprint(i))
			out <- s.PutImmutable(context.Background(), "one-key", bytes.NewReader(payload), int64(len(payload)))
		}(i)
	}
	wg.Wait()
	close(out)
	success := 0
	exists := 0
	for err := range out {
		if err == nil {
			success++
		} else if errors.Is(err, backend.ErrExists) {
			exists++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || exists != 7 {
		t.Fatalf("success=%d exists=%d", success, exists)
	}
	got := readObject(t, s, "one-key")
	if len(got) != 1 {
		t.Fatal("concurrent object changed")
	}
}

func TestCanceledUploadAndBoundedList(t *testing.T) {
	top := newTopology(t, 3)
	s := top.Open(t, filepath.Join(t.TempDir(), "index.db"))
	defer s.Close()
	for _, key := range []string{"a", "b"} {
		if err := s.Put(context.Background(), key, bytes.NewReader([]byte(key)), 1); err != nil {
			t.Fatal(err)
		}
	}
	s.cfg.MaxListEntries = 1
	if objects, err := s.List(context.Background(), ""); !errors.Is(err, ErrListLimit) || objects != nil {
		t.Fatalf("unbounded list: %v %v", objects, err)
	}
	var started atomic.Int32
	release := make(chan struct{})
	blocked := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started.Add(1)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer blocked.Close()
	defer close(release)
	top.mu.Lock()
	for i := range top.members {
		top.members[i].Endpoints = []string{blocked.URL}
	}
	top.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.PutImmutable(ctx, "canceled", bytes.NewReader([]byte("cancel")), 6) }()
	deadline := time.After(2 * time.Second)
	for started.Load() < 3 {
		select {
		case <-deadline:
			t.Fatal("uploads did not start")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled upload stuck")
	}
	if _, err := s.Stat(context.Background(), "canceled"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatal("canceled upload published")
	}
}

func BenchmarkRF3LocalHTTPPut(b *testing.B) {
	benchmarkRF3LocalHTTPPut(b, true)
}

// The same end-to-end benchmark with the optional file-import capability
// hidden measures the durable streaming path without changing product code.
func BenchmarkRF3LocalHTTPPutStreaming(b *testing.B) {
	benchmarkRF3LocalHTTPPut(b, false)
}

func benchmarkRF3LocalHTTPPut(b *testing.B, fileImport bool) {
	top := newTopologyWithImport(b, 3, fileImport)
	s := top.Open(b, filepath.Join(b.TempDir(), "index.db"))
	defer s.Close()
	payload := bytes.Repeat([]byte("replicated throughput"), 1<<14)
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		binary.LittleEndian.PutUint64(payload, uint64(i))
		if err := s.Put(context.Background(), "throughput", bytes.NewReader(payload), int64(len(payload))); err != nil {
			b.Fatal(err)
		}
	}
}
