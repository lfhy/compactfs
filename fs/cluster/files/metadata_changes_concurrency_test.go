package files

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

// TestMetadataLongPollReadDoesNotHoldStateLock covers both metadata.changes
// reads: the initial reply and the 25ms RAM hint. Either read may block in the
// local metadata store, but the namespace state lock must not be held across
// it, so unrelated getattr must still finish. The reply path revalidates the
// session and admission epoch after the read before delivering a page.
func TestMetadataLongPollReadDoesNotHoldStateLock(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	enableFixtureMetadataChanges(t, f)
	read := f.server.cfg.ReadMetadataChanges
	var calls atomic.Int64
	entered := make(chan int64, 4)
	release := make(chan struct{}, 4)
	f.server.cfg.ReadMetadataChanges = func(ctx context.Context, after meta.ChangeCursor, limit int) (meta.ChangePage, error) {
		if n := calls.Add(1); n >= 2 {
			entered <- n
			select {
			case <-release:
			case <-ctx.Done():
				return meta.ChangePage{}, ctx.Err()
			}
		}
		return read(ctx, after, limit)
	}
	client := f.dial("reader", nil)
	other := f.dial("writer", nil)
	initial, err := client.call(context.Background(), "metadata.changes", request{})
	if err != nil || initial.Changes == nil {
		t.Fatalf("initial poll reply=%+v err=%v", initial.Changes, err)
	}

	pollCtx, cancelPoll := context.WithCancel(context.Background())
	defer cancelPoll()
	pollDone := make(chan error, 1)
	go func() {
		_, err := client.call(pollCtx, "metadata.changes", request{ChangesAfter: initial.Changes.Page.Next})
		pollDone <- err
	}()
	assertReadDuringBlockedPoll := func() {
		t.Helper()
		readCtx, cancelRead := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancelRead()
		entry, err := other.GetAttr(readCtx, 1)
		if err != nil || entry.Inode != 1 {
			t.Fatalf("getattr while a poll read is blocked: entry=%+v err=%v", entry, err)
		}
	}
	for {
		select {
		case n := <-entered:
			// The long-poll reply read and its waiting hint both run with the
			// namespace state lock released.
			if n > 3 {
				release <- struct{}{}
				continue
			}
			assertReadDuringBlockedPoll()
			release <- struct{}{}
			if n == 3 {
				cancelPoll()
				select {
				case <-pollDone:
				case <-time.After(2 * time.Second):
					t.Fatal("long poll did not stop after cancellation")
				}
				return
			}
		case <-time.After(2 * time.Second):
			t.Fatal("long poll did not reach a blocked read")
		}
	}
}
