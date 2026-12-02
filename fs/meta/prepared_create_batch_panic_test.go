package meta

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// A panic while installing a batch whose native command may already be durable
// must not leave the directory, namespace mutation or in-memory namespace locks
// held. The published range cannot be rolled back online, so recovery stays
// sticky until restart.
func TestPrepareCreateBatchPublishPanicReleasesLocksAndEntersRecovery(t *testing.T) {
	ns, _, _ := newPreparedModificationFixture(t)
	batch := &PreparedCreateBatch{
		namespace: ns,
		dirLock:   &sync.Mutex{},
		sequence:  9,
	}
	batch.dirLock.Lock()
	ns.mutationMu.Lock()
	err := batch.Publish(9)
	if !errors.Is(err, ErrPreparedCreateBatchPanic) {
		t.Fatalf("panic publish error=%v", err)
	}
	if !ns.RecoveryRequired() {
		t.Fatal("panic publish did not enter namespace recovery")
	}
	done := make(chan struct{})
	go func() {
		ns.mutationMu.Lock()
		ns.mutationMu.Unlock()
		ns.mu.Lock()
		ns.mu.Unlock()
		batch.dirLock.Lock()
		batch.dirLock.Unlock()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("namespace publication locks remained held after panic")
	}
	batch.Abort()
	batch.FailClosed()
}
