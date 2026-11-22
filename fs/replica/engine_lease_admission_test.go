package replica

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

func TestWriterLeaseAdmissionRejectsFencedRevokedAndExpiredCommits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	a, err := cm.Open(cm.Config{Directory: filepath.Join(dir, "authority"), ClusterID: "lease-admission", NodeID: "meta", PeerNodeID: "raft:lease-admission", Incarnation: "generation", Epoch: 1, Role: cm.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.OpenBolt(filepath.Join(dir, "namespace.db"), meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	engine, err := NewEngine(base, a, "namespace")
	if err != nil {
		_ = base.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	leases, err := writerlease.New(a, 32)
	if err != nil {
		_ = engine.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	cfg := raft.Config{Directory: filepath.Join(dir, "raft"), ClusterID: "lease-admission", NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err = raft.Initialize(cfg); err != nil {
		_ = engine.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(ctx, cfg, func(context.Context, cm.Status) error { return nil }); err != nil {
		_ = engine.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal("authority never activated")
		case <-time.After(10 * time.Millisecond):
		}
	}
	objects := &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}
	namespace, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		_ = engine.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	fileSystem, err := core.New(core.Config{Namespace: namespace, Chunks: objects, ChunkSize: 1024, Workers: 1, WriteQueue: 8})
	if err != nil {
		_ = engine.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = fileSystem.Close()
		_ = engine.Close()
		_ = a.Close()
	})
	file, err := fileSystem.CreateFile(ctx, 1, "leased", 0)
	if err != nil {
		t.Fatal(err)
	}
	original := bytes.Repeat([]byte("old"), 300)
	if _, err = file.WriteAt(ctx, original, 0); err != nil {
		t.Fatal(err)
	}
	before, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	oldLease, err := leases.Acquire(ctx, writerlease.Request{FileID: file.Inode(), WriterID: "writer-old", SessionID: "session-old", HandleID: "handle-old", Start: 0, End: before.Size, TTL: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	replacement := bytes.Repeat([]byte("new"), 300)
	replacementRef, err := objects.Put(ctx, replacement)
	if err != nil {
		t.Fatal(err)
	}
	if fence, err := leases.FenceAll(ctx, "test Meta activation"); err != nil || fence == 0 {
		t.Fatalf("fence generation=%d error=%v", fence, err)
	}
	_, err = file.CommitExternalBeforeAdmitted(ctx, core.ExternalVersion(before), before.Size, []core.ExternalChunk{{Index: 0, Ref: replacementRef}}, time.Time{}, func(ctx context.Context) error {
		return leases.Validate(ctx, oldLease)
	})
	if !errors.Is(err, writerlease.ErrStale) {
		t.Fatalf("fenced commit error=%v", err)
	}
	after, err := file.ExternalSnapshot(ctx)
	if err != nil || core.ExternalVersion(after) != core.ExternalVersion(before) {
		t.Fatalf("fenced commit changed metadata: %v", err)
	}
	got := make([]byte, len(original))
	if _, err = file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, original) {
		t.Fatalf("fenced commit changed data: error=%v equal=%t", err, bytes.Equal(got, original))
	}
	current, err := leases.Acquire(ctx, writerlease.Request{FileID: file.Inode(), WriterID: "writer-new", SessionID: "session-new", HandleID: "handle-new", Start: 0, End: before.Size, TTL: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = file.CommitExternalBeforeAdmitted(ctx, core.ExternalVersion(after), before.Size, []core.ExternalChunk{{Index: 0, Ref: replacementRef}}, time.Time{}, func(ctx context.Context) error {
		return leases.Validate(ctx, current)
	}); err != nil {
		t.Fatal(err)
	}
	got = make([]byte, len(replacement))
	if _, err = file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("fenced commit replacement was not published: error=%v equal=%t", err, bytes.Equal(got, replacement))
	}
	published, err := file.ExternalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if revoked, err := leases.RevokeSelection(ctx, writerlease.RevokeRequest{ID: current.ID, Epoch: current.Epoch, Fence: current.Fence, Reason: "test administrative revoke"}); err != nil || revoked.Revoked != 1 {
		t.Fatalf("administrative revoke: result=%+v error=%v", revoked, err)
	}
	replacement2 := bytes.Repeat([]byte("nxt"), 300)
	replacementRef2, err := objects.Put(ctx, replacement2)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.CommitExternalBeforeAdmitted(ctx, core.ExternalVersion(published), before.Size, []core.ExternalChunk{{Index: 0, Ref: replacementRef2}}, time.Time{}, func(ctx context.Context) error {
		return leases.Validate(ctx, current)
	})
	if !errors.Is(err, writerlease.ErrStale) {
		t.Fatalf("administratively revoked commit error=%v", err)
	}
	afterRevoke, err := file.ExternalSnapshot(ctx)
	if err != nil || core.ExternalVersion(afterRevoke) != core.ExternalVersion(published) {
		t.Fatalf("revoked commit changed metadata: %v", err)
	}
	got = make([]byte, len(replacement))
	if _, err = file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("revoked commit changed data: error=%v equal=%t", err, bytes.Equal(got, replacement))
	}
	expired, err := leases.Acquire(ctx, writerlease.Request{FileID: file.Inode(), WriterID: "writer-expired", SessionID: "session-expired", HandleID: "handle-expired", Start: 0, End: before.Size, TTL: writerlease.MinTTL})
	if err != nil {
		t.Fatal(err)
	}
	expiredReplacement := bytes.Repeat([]byte("exp"), 300)
	expiredRef, err := objects.Put(ctx, expiredReplacement)
	if err != nil {
		t.Fatal(err)
	}
	timer := time.NewTimer(time.Until(expired.Expires) + 100*time.Millisecond)
	select {
	case <-ctx.Done():
		timer.Stop()
		t.Fatal(ctx.Err())
	case <-timer.C:
	}
	if err := leases.Validate(ctx, expired); !errors.Is(err, writerlease.ErrStale) {
		t.Fatalf("expired lease validation error=%v", err)
	}
	// A still-future plan deadline isolates the durable writerlease admission
	// from the separate plan-deadline check inside core.external.
	_, err = file.CommitExternalBeforeAdmitted(ctx, core.ExternalVersion(published), before.Size, []core.ExternalChunk{{Index: 0, Ref: expiredRef}}, time.Now().Add(time.Minute), func(ctx context.Context) error {
		return leases.Validate(ctx, expired)
	})
	if !errors.Is(err, writerlease.ErrStale) {
		t.Fatalf("expired commit error=%v", err)
	}
	afterExpiry, err := file.ExternalSnapshot(ctx)
	if err != nil || core.ExternalVersion(afterExpiry) != core.ExternalVersion(published) {
		t.Fatalf("expired commit changed metadata: %v", err)
	}
	got = make([]byte, len(replacement))
	if _, err = file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, replacement) {
		t.Fatalf("expired commit changed data: error=%v equal=%t", err, bytes.Equal(got, replacement))
	}
}
