package authority_test

import (
	"context"
	"errors"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestDeletionFenceEndFailsClosedOnFollower pins the classification used by
// the Meta GC cleanup: a replica that lost the leader role cannot propose an
// end and must say so immediately. It must not queue a proposal, advance its
// journal or reuse the retryable unstable-cut sentinel -- a bounded retry loop
// that treats a lost role as transient keeps the serving RPC handler (and with
// it graceful shutdown) alive for its whole deadline.
func TestDeletionFenceEndFailsClosedOnFollower(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f := fixture(t, t.TempDir())
	defer f.close()
	f.activate(t)
	before := f.follower.Status()
	if before.Role != cm.Follower {
		t.Fatalf("fixture follower role = %s", before.Role)
	}
	err := f.follower.EndDeletionFence(ctx, "0123456789abcdef0123456789abcdef", 1)
	if !errors.Is(err, cm.ErrNotLeader) {
		t.Fatalf("follower end err = %v, want ErrNotLeader", err)
	}
	if errors.Is(err, cm.ErrUnstableCut) || errors.Is(err, cm.ErrNotReady) {
		t.Fatalf("follower role loss was reported as retryable: %v", err)
	}
	after := f.follower.Status()
	if after.Last != before.Last || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
		t.Fatalf("follower journal moved on a refused end: before=%+v after=%+v", before, after)
	}
}
