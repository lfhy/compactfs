package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

// quiesceBlockingTruncate pauses inside the real core Truncate while the RPC
// handler already owns the shared-file mutex and has released the state lock.
type quiesceBlockingTruncate struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *quiesceBlockingTruncate) Truncate(ctx context.Context, size int64) error {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.Truncate(ctx, size)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// TestQuiesceCancelWhileSharedStatOwnsFileLock covers the real WebSocket
// handler and Local backend: an admitted Stat owns f.mu, Quiesce is canceled
// while waiting for it, the canceled barrier is released so other inodes keep
// working, the stat keeps its ownership and completes, and a later Quiesce
// drains and captures successfully.
func TestQuiesceCancelWhileSharedStatOwnsFileLock(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	file, err := writer.CreateData(ctx, 1, "quiesce-stat", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("quiesce drains a shared stat before capture")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	if shared == nil {
		fixture.server.mu.Unlock()
		t.Fatal("missing shared file")
	}
	blocked := &blockingActualStat{
		DataFile: shared.file,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	shared.file = blocked
	fixture.server.mu.Unlock()
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blocked.release) }) }
	defer unblock()

	statDone := make(chan error, 1)
	go func() {
		entry, err := writer.GetAttr(ctx, file.Inode())
		if err == nil && entry.Inode != file.Inode() {
			err = fmt.Errorf("stat inode=%d want=%d", entry.Inode, file.Inode())
		}
		statDone <- err
	}()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("shared stat did not reach the pause")
	}

	quiesceCtx, cancelQuiesce := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancelQuiesce()
	captured := make(chan struct{}, 1)
	started := time.Now()
	err = fixture.server.Quiesce(quiesceCtx, func() error {
		captured <- struct{}{}
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("quiesce while shared stat owns f.mu = %v, want deadline", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("quiesce cancel took %v", elapsed)
	}
	select {
	case <-captured:
		t.Fatal("capture ran while the shared stat owned f.mu")
	default:
	}

	// The canceled attempt must not leave the barrier installed: a mutation on
	// another inode succeeds while the first stat is still blocked.
	created, err := writer.CreateData(ctx, 1, "after-cancel", 0)
	if err != nil {
		t.Fatalf("mutation after canceled quiesce: %v", err)
	}
	if err := created.Close(ctx); err != nil {
		t.Fatal(err)
	}

	unblock()
	select {
	case err := <-statDone:
		if err != nil {
			t.Fatalf("pending stat: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("pending stat did not finish")
	}

	captured = make(chan struct{}, 1)
	if err := fixture.server.Quiesce(ctx, func() error {
		captured <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("quiesce after cancellation: %v", err)
	}
	select {
	case <-captured:
	default:
		t.Fatal("capture did not run after the retry")
	}

	got := make([]byte, len(payload))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, payload) {
		t.Fatalf("reopen payload n=%d err=%v equal=%t", n, err, bytes.Equal(got, payload))
	}
}

// TestQuiesceWaitsForAdmittedFileMutation covers a mutation already admitted
// through the real RPC path when the barrier is installed. Capture must not run
// until the core mutation has finished, and the barrier must then release.
func TestQuiesceWaitsForAdmittedFileMutation(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	file, err := writer.CreateData(ctx, 1, "quiesce-truncate", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("admitted truncate drains before capture")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	fixture.server.mu.Lock()
	shared := fixture.server.files[file.Inode()]
	if shared == nil {
		fixture.server.mu.Unlock()
		t.Fatal("missing shared file")
	}
	blocked := &quiesceBlockingTruncate{
		DataFile: shared.file,
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	shared.file = blocked
	fixture.server.mu.Unlock()
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blocked.release) }) }
	defer unblock()

	truncateDone := make(chan error, 1)
	go func() { truncateDone <- file.Truncate(ctx, int64(len(payload)/2)) }()
	select {
	case <-blocked.entered:
	case <-ctx.Done():
		t.Fatal("truncate did not reach core")
	}

	captured := make(chan struct{}, 1)
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- fixture.server.Quiesce(ctx, func() error {
			captured <- struct{}{}
			return nil
		})
	}()
	select {
	case <-captured:
		t.Fatal("capture ran before the admitted truncate finished")
	case err := <-quiesceDone:
		t.Fatalf("quiesce returned before the admitted truncate finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	unblock()
	select {
	case err := <-truncateDone:
		if err != nil {
			t.Fatalf("truncate: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("truncate did not finish")
	}
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("quiesce did not finish")
	}
	select {
	case <-captured:
	default:
		t.Fatal("capture did not run")
	}
}

// TestQuiesceRejectsHTTPWritePlanWithoutConsumingIt covers the compatibility
// HTTP body path: while the barrier is installed a signed write plan is
// refused with 503 and left intact, the file is not changed, and the same plan
// succeeds after the capture completes.
func TestQuiesceRejectsHTTPWritePlanWithoutConsumingIt(t *testing.T) {
	f := newHTTPTransferFixture(t, 64<<10, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	original := []byte("original bytes")
	if n, err := f.file.WriteAt(ctx, original, 0); err != nil || n != len(original) {
		t.Fatalf("write original n=%d err=%v", n, err)
	}
	if err := f.file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	payload := []byte("blocked by the snapshot barrier")
	p := f.plan(t, "write", payload)

	entered := make(chan struct{})
	release := make(chan struct{})
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- f.server.Quiesce(ctx, func() error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("capture did not start")
	}
	resp, err := http.DefaultClient.Do(f.request(t, p, payload))
	if err != nil {
		t.Fatalf("blocked transfer: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("write during quiesce status=%d want 503", resp.StatusCode)
	}
	f.assertUnchanged(t, original)

	close(release)
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("quiesce did not finish")
	}

	resp, err = http.DefaultClient.Do(f.request(t, p, payload))
	if err != nil {
		t.Fatalf("retried transfer: %v", err)
	}
	ack, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("retried transfer status=%d body=%q err=%v", resp.StatusCode, ack, err)
	}
	f.assertUnchanged(t, payload)
}

// TestQuiesceBarrierRejectsMutationsKeepsReads installs the barrier through a
// real capture callback and checks the admission split: namespace mutations and
// handle data mutations fail fast with EBUSY, reads continue, a second capture
// is refused, and the barrier releases when the callback returns.
func TestQuiesceBarrierRejectsMutationsKeepsReads(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	file, err := writer.CreateData(ctx, 1, "quiesce-visible", 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("visible during capture")
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	quiesceDone := make(chan error, 1)
	go func() {
		quiesceDone <- fixture.server.Quiesce(ctx, func() error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("capture did not start")
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	if _, err := writer.CreateData(ctx, 1, "blocked-create", 0); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("create during quiesce = %v, want EBUSY", err)
	}
	if err := file.Truncate(ctx, 1); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("truncate during quiesce = %v, want EBUSY", err)
	}
	if entry, err := writer.GetAttr(ctx, file.Inode()); err != nil || entry.Inode != file.Inode() {
		t.Fatalf("read during quiesce: entry=%+v err=%v", entry, err)
	}
	if _, err := writer.Lookup(ctx, 1, "quiesce-visible"); err != nil {
		t.Fatalf("lookup during quiesce: %v", err)
	}
	if err := fixture.server.Quiesce(ctx, func() error {
		t.Error("second capture ran")
		return nil
	}); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("concurrent quiesce = %v, want EBUSY", err)
	}

	close(release)
	select {
	case err := <-quiesceDone:
		if err != nil {
			t.Fatalf("quiesce: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("quiesce did not finish")
	}
	created, err := writer.CreateData(ctx, 1, "after-capture", 0)
	if err != nil {
		t.Fatalf("mutation after capture: %v", err)
	}
	if err := created.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
