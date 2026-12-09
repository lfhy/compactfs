package files

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
)

// disconnectRPC drops only the authenticated control connection. The server,
// its catalog and the Data replicas stay alive, which is the client-side
// analogue of a writer whose network path was interrupted.
func (f *directFixture) disconnectRPC() {
	f.client.connectionMu.RLock()
	rpc := f.client.rpc
	f.client.connectionMu.RUnlock()
	_ = rpc.Close()
}

// TestDirectReconnectRejectsStaleHandleAndOrphanPublish covers the client half
// of the direct/session fencing contract with a real Files/RF3 fixture:
//
//  1. a handle from generation 1 prepares and uploads an object;
//  2. the control transport drops and the client reconnects as generation 2;
//  3. the previous session and its unpublished plan are closed immediately;
//  4. the old handle can neither write nor publish the prepared object;
//  5. the committed baseline mapping is unchanged and the orphan object is
//     absent from placement;
//  6. a fresh handle writes and the new bytes are read back from a peer.
func TestDirectReconnectRejectsStaleHandleAndOrphanPublish(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	baseline := bytes.Repeat([]byte{'b'}, 64<<10)
	file, err := f.client.CreateData(ctx, 1, "direct-reconnect-estale", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, baseline, 0); err != nil {
		t.Fatal(err)
	}
	oldHandle := file.(*File)
	staleGeneration := oldHandle.generation
	if staleGeneration != 1 {
		t.Fatalf("initial handle generation = %d, want 1", staleGeneration)
	}
	f.client.connectionMu.RLock()
	oldSession := f.client.session
	f.client.connectionMu.RUnlock()

	orphan := bytes.Repeat([]byte{'o'}, len(baseline))
	begin, err := oldHandle.call(ctx, "direct.begin", request{Offset: 0, Size: int64(len(orphan)), GrantFormat: directGrantFormat})
	if err != nil || begin.Direct == nil {
		t.Fatalf("orphan begin reply=%+v err=%v", begin.Direct, err)
	}
	plan := *begin.Direct
	object, receipts, err := oldHandle.uploadLeaf(ctx, &plan, orphan, chunk.Hash(orphan), directObject{})
	if err != nil || object.ID == "" || object.Existing || len(receipts) != 3 {
		t.Fatalf("orphan upload object=%+v receipts=%d err=%v", object, len(receipts), err)
	}

	f.disconnectRPC()
	if _, err := f.client.GetAttr(ctx, 1); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if got := f.client.connectionGeneration(); got != 2 {
		t.Fatalf("generation after reconnect = %d, want 2", got)
	}
	f.server.mu.Lock()
	_, oldSessionOpen := f.server.sessions[oldSession]
	var oldPlanReserved bool
	for _, lease := range f.server.leases {
		if lease.session == oldSession {
			oldPlanReserved = true
		}
	}
	f.server.mu.Unlock()
	if oldSessionOpen || oldPlanReserved {
		t.Fatalf("old session survived reconnect: session_open=%t plan_reserved=%t", oldSessionOpen, oldPlanReserved)
	}

	if _, err := oldHandle.WriteAt(ctx, []byte("stale"), 0); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale handle write error = %v, want ESTALE", err)
	}
	_, err = oldHandle.call(ctx, "direct.publish_commit", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale orphan publish error = %v, want ESTALE", err)
	}
	if oldHandle.generation != staleGeneration {
		t.Fatalf("stale handle silently adopted generation %d", oldHandle.generation)
	}

	reader, err := f.peer.OpenData(ctx, oldHandle.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(baseline))
	if n, err := reader.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, baseline) {
		t.Fatalf("baseline readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, baseline))
	}
	if _, err := f.server.cfg.Store.ResolveChunkReference(ctx, chunk.Hash(orphan), int64(len(orphan))); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("orphan object entered placement: %v", err)
	}

	fresh, err := f.client.OpenData(ctx, oldHandle.Inode())
	if err != nil {
		t.Fatal(err)
	}
	next := bytes.Repeat([]byte{'n'}, len(baseline))
	if n, err := fresh.WriteAt(ctx, next, 0); err != nil || n != len(next) {
		t.Fatalf("fresh write n=%d err=%v", n, err)
	}
	if err := fresh.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	got = make([]byte, len(next))
	if n, err := reader.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, next) {
		t.Fatalf("new mapping readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, next))
	}
	if bytes.Equal(got, orphan) {
		t.Fatal("orphan object overwrote the committed mapping")
	}
	if _, err := oldHandle.call(ctx, "direct.publish_commit", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale publish after fresh commit error = %v, want ESTALE", err)
	}
}
