package authority

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestAdminSnapshotHandlerHashiCorpCreatesSnapshot(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := hashicorpMarkerConfig(t, directory)
	cfg.Role = Leader
	cfg.ReplicationTimeout = 3 * time.Second
	cfg.Hashicorp.Heartbeat, cfg.Hashicorp.Election, cfg.Hashicorp.LeaderLease = 100*time.Millisecond, 100*time.Millisecond, 50*time.Millisecond
	authority, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	domain := &hashicorpStartupPoisonDomain{}
	if err := authority.Register("domain", domain.apply); err != nil {
		t.Fatal(err)
	}
	if err := authority.RegisterWatermark("domain", domain.watermark); err != nil {
		t.Fatal(err)
	}
	if err := authority.RegisterSnapshotParticipant("domain", domain.participant()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := authority.StartHashiCorpRaft(ctx, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	for !authority.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatalf("activate HashiCorp authority: %v", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if _, err := authority.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("value"), nil }); err != nil {
		t.Fatal(err)
	}
	handler := AdminSnapshotHandler(authority)
	value, err := handler(ctx, cluster.Principal{Roles: []string{"admin"}}, MethodSnapshotCreate, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(SnapshotCreateResult)
	if !ok {
		t.Fatalf("snapshot result type %T", value)
	}
	if result.Generation != cfg.Hashicorp.Generation || result.LastIncludedIndex == 0 || result.LastIncludedTerm == 0 ||
		result.Commit < result.LastIncludedIndex || result.Applied < result.LastIncludedIndex ||
		result.Bytes <= 0 || len(result.SHA256) != 64 {
		t.Fatalf("invalid HashiCorp snapshot result: %+v", result)
	}
	second, err := handler(ctx, cluster.Principal{Roles: []string{"admin"}}, MethodSnapshotCreate, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if second.(SnapshotCreateResult).LastIncludedIndex < result.LastIncludedIndex {
		t.Fatalf("second snapshot moved backwards: first=%+v second=%+v", result, second)
	}
}
