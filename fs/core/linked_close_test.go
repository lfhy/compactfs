package core

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"
)

// This is a lifecycle regression, not a durability shortcut: the real write and
// backend Sync complete before an unrelated CreateFile is held inside its actual
// Engine.Update admission. Create still owns topologyMu.RLock and quotaSync.RLock
// there, but Namespace has released its RAM lock. A linked Close needs neither a
// topology mutation nor orphan retirement and must be able to release its owner.
func TestLinkedDurableCloseDoesNotWaitForUnrelatedCreateAdmission(t *testing.T) {
	ctx := context.Background()
	filesystem, engine := newTopologyCreateFixture(t)
	first, err := filesystem.CreateFile(ctx, 1, "durable-linked", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := first.Close(ctx); err != nil {
			t.Errorf("cleanup first owner: %v", err)
		}
	})
	payload := bytes.Repeat([]byte("linked-close-data"), 17)
	if n, err := first.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	second, err := filesystem.OpenFile(ctx, 1, "durable-linked")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := second.Close(ctx); err != nil {
			t.Errorf("cleanup second owner: %v", err)
		}
	})
	if first.h != second.h {
		t.Fatal("two owners did not share the inode Handle")
	}
	if err := first.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if !first.h.syncSatisfied(true) {
		t.Fatal("backend Sync did not establish the shared durable generation")
	}
	assertOwners := func(wantRefs, wantCount int) {
		t.Helper()
		filesystem.openMu.Lock()
		h := filesystem.openHandles[first.Inode()]
		refs := first.h.refs
		count := filesystem.openHandleCount.Load()
		filesystem.openMu.Unlock()
		if refs != wantRefs || count != int64(wantCount) || (wantRefs > 0 && h != first.h) || (wantRefs == 0 && h != nil) {
			t.Fatalf("owner state: refs=%d count=%d mapped=%t; want refs=%d count=%d", refs, count, h != nil, wantRefs, wantCount)
		}
	}
	assertOwners(2, 1)

	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	created := make(chan createResult, 1)
	createJoined := make(chan struct{})
	var result createResult
	createReceived := false
	// Register before starting the goroutine: every exit, including the expected
	// old-production timeout, releases admission and joins Create before the
	// earlier owner/FileSystem cleanup callbacks can run.
	t.Cleanup(func() {
		releaseGate()
		select {
		case <-createJoined:
		case <-time.After(5 * time.Second):
			t.Error("unrelated CreateFile goroutine did not join after gate release")
			return
		}
		if !createReceived {
			result = <-created
			createReceived = true
		}
		if result.err != nil {
			t.Errorf("cleanup unrelated create: %v", result.err)
		}
		if result.file != nil {
			if err := result.file.Close(ctx); err != nil {
				t.Errorf("cleanup unrelated owner: %v", err)
			}
		}
	})
	beforeUpdates := engine.updates()
	engine.mu.Lock()
	engine.gateStarted, engine.gateRelease = started, release
	engine.mu.Unlock()
	go func() {
		defer close(createJoined)
		file, err := filesystem.CreateFile(ctx, 1, "unrelated-create", 37)
		created <- createResult{file: file, err: err}
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("unrelated CreateFile did not reach actual Engine.Update admission")
	}
	if filesystem.topologyMu.TryLock() {
		filesystem.topologyMu.Unlock()
		t.Fatal("blocked CreateFile did not retain topology read ownership")
	}
	if filesystem.quotaSync.TryLock() {
		filesystem.quotaSync.Unlock()
		t.Fatal("blocked CreateFile did not retain quota publication ownership")
	}

	closeBeforeRelease := func(file *File, label string) {
		t.Helper()
		done := make(chan error, 1)
		joined := make(chan struct{})
		t.Cleanup(func() {
			releaseGate()
			select {
			case <-joined:
			case <-time.After(5 * time.Second):
				t.Errorf("%s Close goroutine did not join after admission release", label)
			}
		})
		go func() {
			defer close(joined)
			done <- file.Close(ctx)
		}()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s Close: %v", label, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s linked durable Close waited for unrelated CreateFile admission", label)
		}
		select {
		case <-joined:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s Close returned without its goroutine joining", label)
		}
		file.mu.Lock()
		closed := file.closed
		file.mu.Unlock()
		if !closed {
			t.Fatalf("%s Close did not mark its File owner closed", label)
		}
	}
	closeBeforeRelease(first, "non-final owner")
	assertOwners(1, 1)
	got := make([]byte, len(payload))
	if n, err := second.ReadAt(ctx, got, 0); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("remaining owner read: n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
	closeBeforeRelease(first, "idempotent non-final owner")
	assertOwners(1, 1)
	closeBeforeRelease(second, "final owner")
	assertOwners(0, 0)
	closeBeforeRelease(second, "idempotent final owner")
	assertOwners(0, 0)
	if got := engine.updates(); got != beforeUpdates {
		t.Fatalf("linked Close added metadata updates or released Create: before=%d after=%d", beforeUpdates, got)
	}
	select {
	case <-createJoined:
		t.Fatal("unrelated CreateFile finished before its admission gate was released")
	default:
	}
	entry, err := filesystem.namespace.LookupAttr(1, "durable-linked")
	if err != nil || entry.Inode != first.Inode() || entry.Size != int64(len(payload)) || entry.Nlink != 1 || filesystem.namespace.IsOrphan(first.Inode()) {
		t.Fatalf("linked inode changed during Close: %+v err=%v", entry, err)
	}

	releaseGate()
	select {
	case <-createJoined:
	case <-time.After(5 * time.Second):
		t.Fatal("unrelated CreateFile did not join after admission release")
	}
	result = <-created
	createReceived = true
	if result.err != nil || result.file == nil {
		t.Fatalf("unrelated create: file=%v err=%v", result.file, result.err)
	}
	createdEntry, err := filesystem.namespace.LookupAttr(1, "unrelated-create")
	if err != nil || createdEntry.Inode != result.file.Inode() || createdEntry.Size != 37 || createdEntry.Nlink != 1 {
		t.Fatalf("unrelated create metadata: %+v err=%v", createdEntry, err)
	}
	if err := result.file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if filesystem.openHandleCount.Load() != 0 || filesystem.quota.UsageBytes() != int64(len(payload)+37) {
		t.Fatalf("final ownership/quota: handles=%d quota=%d", filesystem.openHandleCount.Load(), filesystem.quota.UsageBytes())
	}
}
