package server

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestMetaFileRuntimeClosePreservesBorrowedOwnerUntilGateJoins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		returned := make(chan struct{})
		var releaseOnce sync.Once
		var ownedClosed atomic.Bool
		var borrowedReads atomic.Int32
		var ownedCloses atomic.Int32
		gate := newMetaFileGate(t.Context(), func(context.Context) error {
			if ownedClosed.Load() {
				t.Error("view began borrowing an already closed owner")
			}
			borrowedReads.Add(1)
			close(entered)
			<-release // Model a view already blocked in Apply, ignoring cancellation.
			if ownedClosed.Load() {
				t.Error("owner closed while a canceled view still borrowed it")
			}
			borrowedReads.Add(1)
			close(returned)
			return nil
		})
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(release) })
			_ = gate.Close(context.Background())
		})
		owner := metaFileGateCall(gate, t.Context())
		<-entered
		closeOwned := func() error {
			ownedCloses.Add(1)
			select {
			case <-returned:
			default:
				t.Error("owned close ran before the borrowed view returned")
			}
			select {
			case <-gate.done:
			default:
				t.Error("owned close ran before the coordinator joined")
			}
			ownedClosed.Store(true)
			return nil
		}

		attempt, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		defer cancel()
		if err := closeMetaFileRuntime(attempt, gate, closeOwned); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("close abandoned an active borrower: %v", err)
		}
		metaFileGateResult(t, owner, errMetaFileGateClosed)
		if ownedCloses.Load() != 0 || ownedClosed.Load() || borrowedReads.Load() != 1 {
			t.Fatalf("timeout released the borrowed owner: closes=%d closed=%v reads=%d", ownedCloses.Load(), ownedClosed.Load(), borrowedReads.Load())
		}
		if stats := gate.Stats(); stats.Active != 1 || stats.Queued != 0 {
			t.Fatalf("timeout lost the live borrower: %+v", stats)
		}
		select {
		case <-gate.done:
			t.Fatal("coordinator reported joined while the view was still blocked")
		default:
		}

		releaseOnce.Do(func() { close(release) })
		retry, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		if err := closeMetaFileRuntime(retry, gate, closeOwned); err != nil {
			t.Fatalf("fresh-context retry did not join and release the owner: %v", err)
		}
		if ownedCloses.Load() != 1 || !ownedClosed.Load() || borrowedReads.Load() != 2 {
			t.Fatalf("retry did not finish exact ownership: closes=%d closed=%v reads=%d", ownedCloses.Load(), ownedClosed.Load(), borrowedReads.Load())
		}
		if err := gate.Do(t.Context()); !errors.Is(err, errMetaFileGateClosed) {
			t.Fatalf("retired coordinator admitted a new borrower: %v", err)
		}
		if stats := gate.Stats(); stats.Active != 0 || stats.Queued != 0 || stats.Calls != 1 {
			t.Fatalf("retirement left active work or began another view: %+v", stats)
		}
	})
}

func TestMetaFileRuntimeOwnedCloseFailureRemainsRetryableAfterGateJoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var borrowed atomic.Bool
		var views atomic.Int32
		gate := newMetaFileGate(t.Context(), func(context.Context) error {
			borrowed.Store(true)
			views.Add(1)
			borrowed.Store(false)
			return nil
		})
		t.Cleanup(func() { _ = gate.Close(context.Background()) })
		if err := gate.Do(t.Context()); err != nil {
			t.Fatalf("initial fresh view: %v", err)
		}
		failure := errors.New("owned runtime still has a live file")
		var attempts int
		var closed bool
		closeOwned := func() error {
			attempts++
			if borrowed.Load() {
				t.Error("owned close overlapped a view borrower")
			}
			select {
			case <-gate.done:
			default:
				t.Error("owned close did not wait for coordinator join")
			}
			if attempts == 1 {
				return failure
			}
			closed = true
			return nil
		}
		if err := closeMetaFileRuntime(t.Context(), gate, closeOwned); !errors.Is(err, failure) {
			t.Fatalf("owned failure was hidden: %v", err)
		}
		if attempts != 1 || closed {
			t.Fatalf("failed close consumed the owner: attempts=%d closed=%v", attempts, closed)
		}
		if err := gate.Do(t.Context()); !errors.Is(err, errMetaFileGateClosed) {
			t.Fatalf("failed owned close reopened admission: %v", err)
		}
		if err := closeMetaFileRuntime(t.Context(), gate, closeOwned); err != nil {
			t.Fatalf("joined coordinator prevented owned retry: %v", err)
		}
		if attempts != 2 || !closed || views.Load() != 1 {
			t.Fatalf("retry lost owner or restarted its view: attempts=%d closed=%v views=%d", attempts, closed, views.Load())
		}
	})
}

func TestMetaFileRuntimeWithoutCohortClosesOriginalOwner(t *testing.T) {
	owned, err := os.CreateTemp(t.TempDir(), "ordinary-meta-owner-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owned.Close() })
	if _, err := owned.Write([]byte("borrowed owner")); err != nil {
		t.Fatal(err)
	}
	if err := closeMetaFileRuntime(t.Context(), nil, owned.Close); err != nil {
		t.Fatalf("ordinary runtime close changed: %v", err)
	}
	if _, err := owned.Write([]byte("after close")); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("ordinary owned FD was not released: %v", err)
	}
}
