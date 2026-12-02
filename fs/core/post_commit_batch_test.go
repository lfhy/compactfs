package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type batchRangeSyncTestEngine struct {
	*preparedCreateEngine
	confirms       atomic.Int64
	syncs          atomic.Int64
	sequence       atomic.Uint64
	used           bool
	err            error
	syncErr        error
	panicOnConfirm bool
}

func (e *batchRangeSyncTestEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return ctx, func() {}
}

func (e *batchRangeSyncTestEngine) ConfirmPostCommitRange(ctx context.Context, _ meta.PostCommitRangeProof, sequence uint64) (bool, error) {
	e.confirms.Add(1)
	e.sequence.Store(sequence)
	if e.panicOnConfirm {
		panic("batch proof confirmation panic")
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	return e.used, e.err
}

func (e *batchRangeSyncTestEngine) Sync(ctx context.Context) error {
	e.syncs.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.syncErr
}

// The sync-only wrapper keeps the real preparation/native engine while hiding
// the optional range-proof capability for the compatibility case.
type batchSyncOnlyTestEngine struct {
	*preparedCreateEngine
	owner *batchRangeSyncTestEngine
}

func (e *batchSyncOnlyTestEngine) Sync(ctx context.Context) error { return e.owner.Sync(ctx) }

type nilBatchRangeProof struct{}

func (*nilBatchRangeProof) Revoke() {}

func preparePostCommitBatch(t *testing.T) (*PreparedExternalCommitBatch, []*File, *batchRangeSyncTestEngine) {
	t.Helper()
	filesystem, base := newPreparedCreateFixture(t)
	engine := &batchRangeSyncTestEngine{preparedCreateEngine: base}
	filesystem.namespace.Store().Engine = engine
	files := make([]*File, 3)
	items := make([]ExternalDirectBatchItem, len(files))
	refs := make([]chunk.Ref, len(files))
	t.Cleanup(func() {
		engine.err, engine.syncErr, engine.panicOnConfirm = nil, nil, false
		for _, file := range files {
			if file != nil {
				if err := file.Close(context.Background()); err != nil {
					t.Error(err)
				}
			}
		}
	})
	for index := range files {
		body := bytes.Repeat([]byte{byte('a' + index)}, 32)
		file, err := filesystem.CreateFile(t.Context(), 1, fmt.Sprintf("proof-batch-%d", index), int64(len(body)))
		if err != nil {
			t.Fatal(err)
		}
		files[index] = file
		_, version, err := file.ExternalSnapshotForDirectWithVersion(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		items[index] = file.DirectBatchItem(version, int64(len(body)), chunk.Ref{}, 0, true, time.Time{}, nil)
		refs[index], err = filesystem.chunks.Put(t.Context(), body)
		if err != nil {
			t.Fatal(err)
		}
	}
	prepared, err := PrepareExternalDirectBatchAdmitted(t.Context(), items)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prepared.Abort)
	if err := prepared.BindWindows(t.Context(), refs, 37); err != nil {
		t.Fatal(err)
	}
	if err := meta.ApplyReplication(t.Context(), base.Engine, "namespace", 37, prepared.Payload()); err != nil {
		t.Fatal(err)
	}
	engine.confirms.Store(0)
	engine.syncs.Store(0)
	return prepared, files, engine
}

func assertPostCommitBatchGatesReleased(t *testing.T, prepared *PreparedExternalCommitBatch, files []*File) {
	t.Helper()
	for index, file := range files {
		if !file.mu.TryLock() {
			t.Fatalf("file %d gate remained held", index)
		}
		file.mu.Unlock()
		if !file.h.opMu.TryLock() {
			t.Fatalf("file %d handle gate remained held", index)
		}
		file.h.opMu.Unlock()
	}
	done := make(chan error, 1)
	go func() {
		next, err := prepared.fs.namespace.BeginPreparedModification(context.Background())
		if next != nil {
			next.Abort()
		}
		done <- err
	}()
	select {
	case err := <-done:
		if prepared.fs.namespace.RecoveryRequired() {
			if !errors.Is(err, meta.ErrNamespaceRecoveryRequired) {
				t.Fatalf("recovery admission error=%v", err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("namespace mutation gate remained held")
	}
}

func TestPostCommitBatchProofDurabilityAndFallback(t *testing.T) {
	confirmErr := errors.New("batch range confirmation failed")
	syncErr := errors.New("batch fallback native Sync failed")
	for _, test := range []struct {
		name                                                           string
		missingCapability, nilProof, typedNil, orphans, used, canceled bool
		err, syncErr, wantErr                                          error
		wantConfirms, wantSyncs, wantRevokes                           int64
	}{
		{name: "missing-capability", missingCapability: true, wantSyncs: 1, wantRevokes: 1},
		{name: "nil-proof", nilProof: true, wantSyncs: 1},
		{name: "typed-nil-proof", typedNil: true, wantConfirms: 1, wantSyncs: 1},
		{name: "exact", used: true, wantConfirms: 1, wantRevokes: 1},
		{name: "stale", wantConfirms: 1, wantSyncs: 1, wantRevokes: 1},
		{name: "confirmation-error", err: confirmErr, wantErr: confirmErr, wantConfirms: 1, wantRevokes: 1},
		{name: "used-confirmation-error", used: true, err: confirmErr, wantErr: confirmErr, wantConfirms: 1, wantRevokes: 1},
		{name: "fallback-sync-error", syncErr: syncErr, wantErr: syncErr, wantConfirms: 1, wantSyncs: 1, wantRevokes: 1},
		{name: "orphans-pending", used: true, orphans: true, wantSyncs: 1, wantRevokes: 1},
		{name: "canceled", used: true, canceled: true, wantErr: context.Canceled, wantConfirms: 1, wantRevokes: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			prepared, files, engine := preparePostCommitBatch(t)
			engine.used, engine.err, engine.syncErr = test.used, test.err, test.syncErr
			if test.missingCapability {
				prepared.fs.namespace.Store().Engine = &batchSyncOnlyTestEngine{preparedCreateEngine: engine.preparedCreateEngine, owner: engine}
			}
			prepared.fs.orphansPending.Store(test.orphans)
			proof := &rangeProofTest{}
			var candidate meta.PostCommitRangeProof = proof
			if test.nilProof {
				candidate = nil
			} else if test.typedNil {
				candidate = (*nilBatchRangeProof)(nil)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if test.canceled {
				cancel()
			}
			err := prepared.PublishCommitted(ctx, 37, candidate)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("PublishCommitted error=%v want=%v", err, test.wantErr)
			}
			if engine.confirms.Load() != test.wantConfirms || engine.syncs.Load() != test.wantSyncs || proof.revoked.Load() != test.wantRevokes {
				t.Fatalf("confirm/Sync/revoke=%d/%d/%d want=%d/%d/%d", engine.confirms.Load(), engine.syncs.Load(), proof.revoked.Load(), test.wantConfirms, test.wantSyncs, test.wantRevokes)
			}
			if test.wantConfirms != 0 && engine.sequence.Load() != 37 {
				t.Fatalf("confirmed sequence=%d want=37", engine.sequence.Load())
			}
			for index, file := range files {
				if got := file.h.syncSatisfied(true); got != (test.wantErr == nil) {
					t.Fatalf("file %d backend durable=%t error=%v", index, got, err)
				}
				entry, err := prepared.fs.namespace.Get(file.Inode())
				if err != nil || len(entry.Chunks) != 1 || entry.Chunks[0].Hash == "" {
					t.Fatalf("file %d published entry=%+v err=%v", index, entry, err)
				}
			}
			assertPostCommitBatchGatesReleased(t, prepared, files)
			if err := prepared.PublishCommitted(t.Context(), 37, candidate); !errors.Is(err, meta.ErrPreparedModificationConsumed) {
				t.Fatalf("second publication error=%v", err)
			}
		})
	}
}

func TestPostCommitBatchConfirmationPanicReleasesGatesWithoutDurability(t *testing.T) {
	prepared, files, engine := preparePostCommitBatch(t)
	engine.panicOnConfirm = true
	proof := &rangeProofTest{}
	defer proof.Revoke() // The caller retains ownership on a panic before confirmation completes.
	func() {
		defer func() {
			if recovered := recover(); recovered != "batch proof confirmation panic" {
				t.Fatalf("confirmation panic=%v", recovered)
			}
		}()
		_ = prepared.PublishCommitted(t.Context(), 37, proof)
	}()
	if !prepared.fs.namespace.RecoveryRequired() {
		t.Fatal("post-publication panic did not enter namespace recovery")
	}
	for index, file := range files {
		if file.h.syncSatisfied(true) {
			t.Fatalf("file %d was marked durable after confirmation panic", index)
		}
	}
	assertPostCommitBatchGatesReleased(t, prepared, files)
}
