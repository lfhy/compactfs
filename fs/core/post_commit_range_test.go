package core

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

type rangeProofTest struct {
	revoked atomic.Int64
}

func (p *rangeProofTest) Revoke() { p.revoked.Add(1) }

type rangeSyncTestEngine struct {
	meta.Engine
	confirms atomic.Int64
	syncs    atomic.Int64
	sequence atomic.Uint64
	used     bool
	err      error
}

func (e *rangeSyncTestEngine) BeginPostCommitSync(ctx context.Context) (context.Context, func()) {
	return ctx, func() {}
}

func (e *rangeSyncTestEngine) ConfirmPostCommitRange(_ context.Context, _ meta.PostCommitRangeProof, sequence uint64) (bool, error) {
	e.confirms.Add(1)
	e.sequence.Store(sequence)
	return e.used, e.err
}

func (e *rangeSyncTestEngine) Sync(context.Context) error {
	e.syncs.Add(1)
	return nil
}

func newRangeSyncFixture(t *testing.T) (*FileSystem, *rangeSyncTestEngine) {
	t.Helper()
	logEngine, err := meta.OpenLog(filepath.Join(t.TempDir(), "metadata.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	engine := &rangeSyncTestEngine{Engine: logEngine}
	ns, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	filesystem, err := New(Config{
		Namespace: ns,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 1024, Workers: 1, WriteQueue: 1,
	})
	if err != nil {
		_ = logEngine.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := filesystem.Close(); err != nil {
			t.Error(err)
		}
		if err := logEngine.Close(); err != nil {
			t.Error(err)
		}
	})
	return filesystem, engine
}

func TestPostCommitRangeConfirmationFallsBackToFullMetadataSync(t *testing.T) {
	wantErr := errors.New("range confirmation failed")
	for _, tc := range []struct {
		name        string
		used        bool
		err         error
		orphans     bool
		nilProof    bool
		wantConfirm int64
		wantSync    int64
		wantRevoke  int64
	}{
		{name: "missing-proof", nilProof: true, wantSync: 1},
		{name: "exact", used: true, wantConfirm: 1, wantRevoke: 1},
		{name: "stale", used: false, wantConfirm: 1, wantSync: 1, wantRevoke: 1},
		{name: "foreign-or-revoked", used: false, wantConfirm: 1, wantSync: 1, wantRevoke: 1},
		{name: "confirmation-error", used: true, err: wantErr, wantConfirm: 1, wantRevoke: 1},
		{name: "orphans-pending", used: true, orphans: true, wantSync: 1, wantRevoke: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filesystem, engine := newRangeSyncFixture(t)
			engine.used, engine.err = tc.used, tc.err
			filesystem.orphansPending.Store(tc.orphans)
			proof := &rangeProofTest{}
			var candidate meta.PostCommitRangeProof = proof
			if tc.nilProof {
				candidate = nil
			}
			prepared := &PreparedExternalCommit{fs: filesystem}
			beforeSyncs := engine.syncs.Load()
			err := prepared.confirmOrSyncMetadata(t.Context(), candidate, 37)
			if !errors.Is(err, tc.err) {
				t.Fatalf("confirm error=%v want=%v", err, tc.err)
			}
			if got := engine.confirms.Load(); got != tc.wantConfirm {
				t.Fatalf("range confirm calls=%d want=%d", got, tc.wantConfirm)
			}
			if tc.wantConfirm != 0 && engine.sequence.Load() != 37 {
				t.Fatalf("confirmed sequence=%d want=37", engine.sequence.Load())
			}
			if got := engine.syncs.Load() - beforeSyncs; got != tc.wantSync {
				t.Fatalf("native Sync calls=%d want=%d", got, tc.wantSync)
			}
			if got := proof.revoked.Load(); got != tc.wantRevoke {
				t.Fatalf("proof revocations=%d want=%d", got, tc.wantRevoke)
			}
		})
	}
}
