package hashicorpraft

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

func pendingSnapshotTestOptions(dir string) Options {
	return Options{
		Dir: dir, ClusterID: "pending-cluster", NodeID: "node-1", PeerNodeID: "raft:pending-cluster",
		Incarnation: "incarnation-1", Epoch: 7, GroupID: "pending-group", Generation: 1,
		Members: []Member{{ID: "node-1", Address: "127.0.0.1:19001"}},
	}
}

// TestInspectPendingSnapshotValidatesOrFailsClosed pins the startup preflight
// contract for a fresh voter: only a fully validated durable snapshot is
// returned, and any identity or payload drift is an error rather than a nil
// result that would let Node.Start run without its native base.
func TestInspectPendingSnapshotValidatesOrFailsClosed(t *testing.T) {
	ctx := context.Background()
	if pending, err := InspectPendingSnapshot(ctx, pendingSnapshotTestOptions(t.TempDir())); err != nil || pending != nil {
		t.Fatalf("missing snapshot dir pending=%+v err=%v, want nil,nil", pending, err)
	}

	dir := t.TempDir()
	payload := []byte("CPFSAIM1-pending-image")
	digest := sha256.Sum256(payload)
	spec := FreshSnapshotSpec{
		Dir: dir,
		Identity: IdentitySpec{
			ClusterID: "pending-cluster", NodeID: "node-1", PeerNodeID: "raft:pending-cluster",
			Incarnation: "incarnation-1", Epoch: 7, GroupID: "pending-group", Generation: 1,
			Members: []Member{{ID: "node-1", Address: "127.0.0.1:19001"}},
		},
		Payload: payload, PayloadSHA256: hex.EncodeToString(digest[:]),
	}
	if _, err := PrepareFreshStaticSnapshot(spec); err != nil {
		t.Fatal(err)
	}
	pending, err := InspectPendingSnapshot(ctx, pendingSnapshotTestOptions(dir))
	if err != nil {
		t.Fatal(err)
	}
	if pending == nil || pending.Meta.Index != FreshSnapshotIndex || pending.Envelope.AppliedIndex != FreshSnapshotIndex ||
		pending.Envelope.ClusterID != "pending-cluster" || !bytes.Equal(pending.Payload, payload) {
		t.Fatalf("validated pending snapshot=%+v", pending)
	}

	wrong := pendingSnapshotTestOptions(dir)
	wrong.ClusterID = "other-cluster"
	if _, err := InspectPendingSnapshot(ctx, wrong); err == nil {
		t.Fatal("pending snapshot with a foreign cluster identity was accepted")
	}

	stateDir := filepath.Join(dir, snapshotsDirName, snapshotsDirName)
	entries, err := os.ReadDir(stateDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("snapshot entries=%v err=%v", entries, err)
	}
	statePath := filepath.Join(stateDir, entries[0].Name(), "state.bin")
	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xff
	if err := os.WriteFile(statePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectPendingSnapshot(ctx, pendingSnapshotTestOptions(dir)); err == nil {
		t.Fatal("corrupted pending snapshot payload was accepted")
	}
}
