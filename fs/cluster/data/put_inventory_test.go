package data

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	bolt "go.etcd.io/bbolt"
)

type faultImportBackend struct {
	*backend.Local
	fail    error
	delay   time.Duration
	entered chan struct{}
	once    sync.Once
}

func (b *faultImportBackend) ImportFile(ctx context.Context, key string, source *os.File, size int64) error {
	if b.entered != nil {
		b.once.Do(func() { close(b.entered) })
		<-ctx.Done()
		return ctx.Err()
	}
	if b.delay > 0 {
		timer := time.NewTimer(b.delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	if b.fail != nil {
		return b.fail
	}
	return b.Local.ImportFile(ctx, key, source, size)
}

func inventoryTestServerConfig(objects backend.Backend, path string, protectionTTL, requestTimeout time.Duration) ServerConfig {
	return ServerConfig{
		NodeID:             "data-put",
		StorageIncarnation: "disk-put",
		Backend:            objects,
		StagingDir:         filepath.Dir(path) + "/staging",
		RequestTimeout:     requestTimeout,
		MaintenancePath:    path,
		ProtectionTTL:      protectionTTL,
		MinGCAge:           time.Nanosecond,
		Guard:              func(_ context.Context, fn func() error) error { return fn() },
		Authorize:          func(*http.Request, Operation, Transfer) error { return nil },
		SignResponse:       func(*http.Request, Operation, Transfer, http.Header) error { return nil },
	}
}

func newInventoryTestServer(t *testing.T, objects backend.Backend, path string, protectionTTL, requestTimeout time.Duration) *Server {
	t.Helper()
	server, err := NewServer(inventoryTestServerConfig(objects, path, protectionTTL, requestTimeout))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server
}

func inventoryTestTransfer(t *testing.T, payload []byte) (Descriptor, Transfer) {
	t.Helper()
	d, err := NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	return d, Transfer{
		Descriptor:         d,
		NodeID:             "data-put",
		StorageIncarnation: "disk-put",
		UploadID:           "upload-put",
		AttemptID:          "attempt-put",
	}
}

func inventoryTestClient(t *testing.T) *Client {
	t.Helper()
	client, err := NewClient(ClientConfig{
		Authorize:      func(*http.Request, Operation, Transfer) error { return nil },
		VerifyResponse: func(*http.Response, Operation, Transfer) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func inventoryTransactionID(t *testing.T, server *Server) int {
	t.Helper()
	// bbolt advances the meta transaction ID only after a writable commit.
	var id int
	if err := server.inventory.View(func(tx *bolt.Tx) error {
		id = tx.ID()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func inventoryObjectInfo(t *testing.T, server *Server, d Descriptor) ObjectInfo {
	t.Helper()
	var info ObjectInfo
	if err := server.inventory.View(func(tx *bolt.Tx) error {
		value := tx.Bucket(inventoryObjects).Get([]byte(d.ObjectID))
		if value == nil {
			return backend.ErrNotFound
		}
		return json.Unmarshal(value, &info)
	}); err != nil {
		t.Fatal(err)
	}
	return info
}

func TestPUTDefaultInventoryCommitAndCatalogSemantics(t *testing.T) {
	ctx := context.Background()
	payload := bytes.Repeat([]byte("one PUT catalog commit"), 257)
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, local, path, 0, 0)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	receipt, err := client.Put(ctx, node, tr, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 1 {
		t.Fatalf("new object performed %d bbolt write commits, want 1", delta)
	}
	if receipt.DurableAt.IsZero() {
		t.Fatal("receipt omitted durable time")
	}
	first := inventoryObjectInfo(t, server, tr.Descriptor)
	if first.Descriptor != tr.Descriptor || first.DurableAt.IsZero() ||
		!first.ProtectedUntil.After(time.Now().UTC()) {
		t.Fatalf("new object inventory=%+v", first)
	}
	// Default TTL is 10m and the whole request is bounded to 2m. Even if the
	// backend publish consumes the full remaining request window, at least 8m
	// of the descriptor-intent lease remains when success is returned.
	if !first.ProtectedUntil.After(receipt.DurableAt.Add(8 * time.Minute)) {
		t.Fatalf("default intent lease too short: durable=%s protected=%s", receipt.DurableAt, first.ProtectedUntil)
	}
	if _, err := local.Stat(ctx, descriptorKey(tr.Descriptor.ObjectID)); err != nil {
		t.Fatalf("descriptor intent missing: %v", err)
	}
	if info, err := local.Stat(ctx, ObjectKey(tr.Descriptor)); err != nil || info.Size != int64(len(payload)) {
		t.Fatalf("payload missing or wrong size: info=%+v err=%v", info, err)
	}

	tr.UploadID, tr.AttemptID = "retry-upload", "retry-attempt"
	before = inventoryTransactionID(t, server)
	if _, err := client.Put(ctx, node, tr, bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	after = inventoryTransactionID(t, server)
	if delta := after - before; delta != 1 {
		t.Fatalf("existing object performed %d bbolt write commits, want 1", delta)
	}
	second := inventoryObjectInfo(t, server, tr.Descriptor)
	if second.DurableAt != first.DurableAt {
		t.Fatalf("existing object changed DurableAt: first=%s second=%s", first.DurableAt, second.DurableAt)
	}
	if second.ProtectedUntil.Before(first.ProtectedUntil) {
		t.Fatalf("existing object moved protection backwards: first=%s second=%s", first.ProtectedUntil, second.ProtectedUntil)
	}

	// Reopen the real Local backend and bbolt catalog. Startup inventory import
	// must neither renew nor rewrite the exact lease.
	httpServer.Close()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := backend.NewLocal(local.Root)
	if err != nil {
		t.Fatal(err)
	}
	restarted := newInventoryTestServer(t, reopened, path, 0, 0)
	restartedHTTP := httptest.NewServer(restarted)
	t.Cleanup(restartedHTTP.Close)
	third := inventoryObjectInfo(t, restarted, tr.Descriptor)
	if third != second {
		t.Fatalf("restart changed catalog: before=%+v after=%+v", second, third)
	}
	node.Endpoints[0] = restartedHTTP.URL
	got, err := client.Get(ctx, node, tr)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("restart read: bytes=%d err=%v", len(got), err)
	}
}

func TestPUTShortTTLRefreshesProtectionAndGCBoundary(t *testing.T) {
	ctx := context.Background()
	payload := []byte("short TTL receives a post-publication lease")
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "inventory.db")
	const protectionTTL = 500 * time.Millisecond
	server := newInventoryTestServer(t, local, path, protectionTTL, time.Second)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	receipt, err := client.Put(ctx, node, tr, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 2 {
		t.Fatalf("short TTL object performed %d bbolt write commits, want 2", delta)
	}
	info := inventoryObjectInfo(t, server, tr.Descriptor)
	if !info.ProtectedUntil.After(receipt.DurableAt.Add(protectionTTL - 50*time.Millisecond)) {
		t.Fatalf("post-publication lease too short: durable=%s protected=%s", receipt.DurableAt, info.ProtectedUntil)
	}

	firstCondition := DeleteCondition{Epoch: "short-ttl-protected", Before: time.Now().UTC()}
	if _, err := client.InventoryAt(ctx, node, tr.StorageIncarnation, InventoryRequest{Epoch: firstCondition.Epoch, Before: firstCondition.Before, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteObject(ctx, node, tr, firstCondition); !errors.Is(err, ErrProtected) {
		t.Fatalf("GC deleted protected object: %v", err)
	}
	if got, err := client.Get(ctx, node, tr); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("protected object unreadable: bytes=%d err=%v", len(got), err)
	}

	time.Sleep(time.Until(info.ProtectedUntil) + 25*time.Millisecond)
	expiredCondition := DeleteCondition{Epoch: "short-ttl-expired", Before: time.Now().UTC()}
	if _, err := client.InventoryAt(ctx, node, tr.StorageIncarnation, InventoryRequest{Epoch: expiredCondition.Epoch, Before: expiredCondition.Before, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteObject(ctx, node, tr, expiredCondition); err != nil {
		t.Fatal(err)
	}
	if _, err := local.Stat(ctx, ObjectKey(tr.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("expired payload remains: %v", err)
	}
	if _, err := local.Stat(ctx, descriptorKey(tr.Descriptor.ObjectID)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("expired descriptor remains: %v", err)
	}
	if err := server.inventory.View(func(tx *bolt.Tx) error {
		if tx.Bucket(inventoryObjects).Get([]byte(tr.Descriptor.ObjectID)) != nil {
			return errors.New("catalog entry remains")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPUTSlowPublicationRefreshesProtectionFloor(t *testing.T) {
	ctx := context.Background()
	payload := []byte("slow publication consumes the descriptor-intent lease")
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	slow := &faultImportBackend{Local: local, delay: 1500 * time.Millisecond}
	path := filepath.Join(t.TempDir(), "inventory.db")
	const (
		protectionTTL  = 6 * time.Second
		requestTimeout = 5 * time.Second
	)
	server := newInventoryTestServer(t, slow, path, protectionTTL, requestTimeout)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	receipt, err := client.Put(ctx, node, tr, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 2 {
		t.Fatalf("slow publication performed %d bbolt write commits, want 2", delta)
	}
	info := inventoryObjectInfo(t, server, tr.Descriptor)
	if !info.ProtectedUntil.After(receipt.DurableAt.Add(4500 * time.Millisecond)) {
		t.Fatalf("slow publication did not refresh protection: durable=%s protected=%s", receipt.DurableAt, info.ProtectedUntil)
	}
}

func TestPUTPublishFailureKeepsProtectedIntentAcrossRestart(t *testing.T) {
	ctx := context.Background()
	payload := []byte("failed publication leaves descriptor-first intent")
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	publishErr := errors.New("injected publish failure")
	failing := &faultImportBackend{Local: local, fail: publishErr}
	path := filepath.Join(t.TempDir(), "inventory.db")
	const protectionTTL = time.Second
	server := newInventoryTestServer(t, failing, path, protectionTTL, 0)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	if _, err := client.Put(ctx, node, tr, bytes.NewReader(payload)); err == nil {
		t.Fatal("injected publication failure was reported as success")
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 1 {
		t.Fatalf("failed publication performed %d bbolt write commits, want 1", delta)
	}
	first := inventoryObjectInfo(t, server, tr.Descriptor)
	if first.Descriptor != tr.Descriptor || !first.ProtectedUntil.After(time.Now().UTC()) {
		t.Fatalf("intent is not protected: %+v", first)
	}
	if _, err := local.Stat(ctx, ObjectKey(tr.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("failed publication left payload: %v", err)
	}
	if _, err := local.Stat(ctx, descriptorKey(tr.Descriptor.ObjectID)); err != nil {
		t.Fatalf("failed publication dropped descriptor intent: %v", err)
	}
	waitStagingEmpty(t, server.cfg.StagingDir)

	httpServer.Close()
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := backend.NewLocal(local.Root)
	if err != nil {
		t.Fatal(err)
	}
	restarted := newInventoryTestServer(t, reopened, path, protectionTTL, 0)
	restartedHTTP := httptest.NewServer(restarted)
	t.Cleanup(restartedHTTP.Close)
	second := inventoryObjectInfo(t, restarted, tr.Descriptor)
	if second != first {
		t.Fatalf("restart renewed or changed failed intent: before=%+v after=%+v", first, second)
	}
	node.Endpoints[0] = restartedHTTP.URL
	protected := DeleteCondition{Epoch: "failed-intent-protected", Before: time.Now().UTC()}
	if _, err := client.InventoryAt(ctx, node, tr.StorageIncarnation, InventoryRequest{Epoch: protected.Epoch, Before: protected.Before, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteObject(ctx, node, tr, protected); !errors.Is(err, ErrProtected) {
		t.Fatalf("GC removed protected failed intent: %v", err)
	}

	time.Sleep(time.Until(first.ProtectedUntil) + 25*time.Millisecond)
	expired := DeleteCondition{Epoch: "failed-intent-expired", Before: time.Now().UTC()}
	if _, err := client.InventoryAt(ctx, node, tr.StorageIncarnation, InventoryRequest{Epoch: expired.Epoch, Before: expired.Before, Limit: 10}); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteObject(ctx, node, tr, expired); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Stat(ctx, descriptorKey(tr.Descriptor.ObjectID)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("expired descriptor intent remains: %v", err)
	}
}

// A canceled client can observe the request context before the HTTP handler's
// deferred staging cleanup has run. The handler owns that cleanup; wait for
// its bounded completion instead of treating the scheduler order as a leak.
func waitStagingEmpty(t *testing.T, dir string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read staging directory: %v", err)
		}
		if len(entries) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("staging cleanup did not complete: entries=%d", len(entries))
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPUTCancelDuringPublicationKeepsProtectedIntent(t *testing.T) {
	payload := []byte("canceled publication keeps descriptor and inventory")
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blocking := &faultImportBackend{Local: local, entered: make(chan struct{})}
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, blocking, path, time.Hour, 5*time.Second)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := client.Put(ctx, node, tr, bytes.NewReader(payload))
		done <- err
	}()
	select {
	case <-blocking.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("publication never reached descriptor-first intent")
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled publication was reported as success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled publication did not stop")
	}
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 1 {
		t.Fatalf("canceled publication performed %d bbolt write commits, want 1", delta)
	}
	info := inventoryObjectInfo(t, server, tr.Descriptor)
	if !info.ProtectedUntil.After(time.Now().UTC()) {
		t.Fatalf("canceled intent lost protection: %+v", info)
	}
	if _, err := local.Stat(context.Background(), ObjectKey(tr.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("canceled publication left payload: %v", err)
	}
	waitStagingEmpty(t, server.cfg.StagingDir)
}

func TestPUTCancelSlowBodyWritesNoIntent(t *testing.T) {
	payload := make([]byte, 1<<20)
	copy(payload, "slow body")
	_, tr := inventoryTestTransfer(t, payload)
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "inventory.db")
	server := newInventoryTestServer(t, local, path, time.Hour, 5*time.Second)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	client := inventoryTestClient(t)
	node := Node{NodeID: tr.NodeID, Endpoints: []string{httpServer.URL}}

	before := inventoryTransactionID(t, server)
	ctx, cancel := context.WithCancel(context.Background())
	reader, writer := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := client.Put(ctx, node, tr, reader)
		done <- err
	}()
	if _, err := writer.Write(payload[:1]); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		entries, _ := os.ReadDir(server.cfg.StagingDir)
		if len(entries) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slow body never acquired staging ownership")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	_ = writer.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled slow body was reported as success")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled slow body did not stop")
	}
	_ = reader.Close()
	after := inventoryTransactionID(t, server)
	if delta := after - before; delta != 0 {
		t.Fatalf("canceled slow body performed %d bbolt write commits, want 0", delta)
	}
	if _, err := local.Stat(context.Background(), descriptorKey(tr.Descriptor.ObjectID)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("canceled slow body wrote descriptor intent: %v", err)
	}
	deadline = time.Now().Add(time.Second)
	for {
		entries, _ := os.ReadDir(server.cfg.StagingDir)
		if len(entries) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("canceled slow body left staging entries: %d", len(entries))
		}
		time.Sleep(time.Millisecond)
	}
}
