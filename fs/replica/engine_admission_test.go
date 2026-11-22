package replica

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

func TestStrictEngineRejectsMetadataBeforeAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	a, err := cm.Open(cm.Config{Directory: filepath.Join(dir, "authority"), ClusterID: "admission", NodeID: "meta", PeerNodeID: "raft:admission", Incarnation: "generation", Epoch: 1, Role: cm.Follower, Weighted: true, ReplicationTimeout: 2 * time.Second})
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
	cfg := raft.Config{Directory: filepath.Join(dir, "raft"), ClusterID: "admission", NodeID: "meta", Members: []raft.Member{{ID: "meta", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err = raft.Initialize(cfg); err != nil {
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(ctx, cfg, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close(); _ = a.Close() })
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal("authority never activated")
		case <-time.After(10 * time.Millisecond):
		}
	}
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	stale := errors.New("stale writer lease")
	calls := 0
	ctx = meta.WithCommitAdmission(ctx, func(context.Context) error { calls++; return stale })
	if _, err := ns.Create(ctx, 1, "rejected", meta.KindFile, 0o600, 1, 1); !errors.Is(err, stale) {
		t.Fatalf("admission result: %v", err)
	}
	if calls != 1 {
		t.Fatalf("admission calls=%d", calls)
	}
	if _, err := ns.Lookup(1, "rejected"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("rejected mutation became visible: %v", err)
	}
	ctx = meta.WithCommitAdmission(context.WithoutCancel(ctx), func(context.Context) error { calls++; return nil })
	if _, err := ns.Create(ctx, 1, "admitted", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("admission calls=%d", calls)
	}
	if _, err := ns.Lookup(1, "admitted"); err != nil {
		t.Fatal(err)
	}
}
