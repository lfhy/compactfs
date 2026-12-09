package data

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

type blockingImmutable struct {
	*backend.Local
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
	releaseOnce sync.Once
}

func (b *blockingImmutable) unblock() {
	b.releaseOnce.Do(func() { close(b.release) })
}

func (b *blockingImmutable) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	b.once.Do(func() { close(b.entered) })
	select {
	case <-b.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	return b.Local.PutImmutable(ctx, key, r, size)
}

func admissionFixture(t *testing.T, wait time.Duration, queue int) (Transfer, Transfer, Transfer, *backend.Local, *blockingImmutable, *Server) {
	t.Helper()
	local, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blocker := &blockingImmutable{Local: local, entered: make(chan struct{}), release: make(chan struct{})}
	server, err := NewServer(ServerConfig{
		NodeID: "node-a", StorageIncarnation: "disk-a", Backend: blocker,
		StagingDir: t.TempDir(), MaxConcurrent: 1, AdmissionWait: wait, AdmissionQueue: queue,
		Authorize: allow,
	})
	if err != nil {
		t.Fatal(err)
	}
	makeTransfer := func(body string) Transfer {
		payload := []byte(body)
		descriptor, err := NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
		if err != nil {
			t.Fatal(err)
		}
		return Transfer{Descriptor: descriptor, NodeID: "node-a", StorageIncarnation: "disk-a", UploadID: "upload-" + body, AttemptID: "attempt-" + body}
	}
	return makeTransfer("first-payload"), makeTransfer("second-payload"), makeTransfer("third-payload"), local, blocker, server
}

func putAsync(c *Client, node Node, tr Transfer, payload []byte) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := c.Put(context.Background(), node, tr, bytes.NewReader(payload))
		done <- err
	}()
	return done
}

func waitFor(t *testing.T, ch <-chan error, label string) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("%s did not complete", label)
	}
}

func TestServerAdmissionWaitsForBoundedSlot(t *testing.T) {
	first, second, _, _, blocker, server := admissionFixture(t, time.Second, 0)
	defer blocker.unblock()
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	client := clientFor(t)
	node := Node{NodeID: first.NodeID, Endpoints: []string{httpServer.URL}}

	firstDone := putAsync(client, node, first, []byte("first-payload"))
	select {
	case <-blocker.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first upload did not reach the backend")
	}
	secondDone := putAsync(client, node, second, []byte("second-payload"))
	select {
	case err := <-secondDone:
		t.Fatalf("second upload returned before a slot was available: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	blocker.unblock()
	waitFor(t, firstDone, "first upload")
	waitFor(t, secondDone, "second upload")
}

func TestServerAdmissionQueueIsBounded(t *testing.T) {
	first, second, third, _, blocker, server := admissionFixture(t, time.Second, 1)
	defer blocker.unblock()
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	client := clientFor(t)
	node := Node{NodeID: first.NodeID, Endpoints: []string{httpServer.URL}}

	firstDone := putAsync(client, node, first, []byte("first-payload"))
	select {
	case <-blocker.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first upload did not reach the backend")
	}
	secondDone := putAsync(client, node, second, []byte("second-payload"))
	select {
	case err := <-secondDone:
		t.Fatalf("second upload did not queue: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	thirdDone := putAsync(client, node, third, []byte("third-payload"))
	select {
	case err := <-thirdDone:
		if !IsCapacityBusy(err) {
			t.Fatalf("third upload error = %v, want capacity busy", err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("third upload was admitted despite a full waiter queue")
	}
	blocker.unblock()
	waitFor(t, firstDone, "first upload")
	waitFor(t, secondDone, "second upload")
}

func TestServerAdmissionTimesOutWithPreAdmissionBusy(t *testing.T) {
	first, second, _, local, blocker, server := admissionFixture(t, 50*time.Millisecond, 0)
	defer blocker.unblock()
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	client := clientFor(t)
	node := Node{NodeID: first.NodeID, Endpoints: []string{httpServer.URL}}

	firstDone := putAsync(client, node, first, []byte("first-payload"))
	select {
	case <-blocker.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first upload did not reach the backend")
	}
	secondDone := putAsync(client, node, second, []byte("second-payload"))
	select {
	case err := <-secondDone:
		if !IsCapacityBusy(err) {
			t.Fatalf("second upload error = %v, want capacity busy", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second upload was not refused after the bounded wait")
	}
	if _, err := local.Stat(context.Background(), ObjectKey(second.Descriptor)); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("refused upload left an object: %v", err)
	}
	blocker.unblock()
	waitFor(t, firstDone, "first upload")
}
