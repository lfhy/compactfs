package authority

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
)

func localSnapshotRestartSource(t *testing.T, ctx context.Context) (raft.Snapshot, LocalSnapshotInfo, string) {
	t.Helper()
	directory := t.TempDir()
	source := openLocalSnapshotNode(t, ctx, directory, true, false)
	commitLocalSnapshotValue(t, ctx, source.authority, "alpha", "one")
	commitLocalSnapshotValue(t, ctx, source.authority, "beta", "two")
	commitLocalSnapshotValue(t, ctx, source.authority, "alpha", "three")
	waitLocalSnapshotApplied(t, ctx, source.authority, 3)
	snapshot, err := source.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info, err := source.authority.InspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = source.authority.Close(); err != nil {
		t.Fatal(err)
	}
	return snapshot, info, directory
}

func openLocalSnapshotRestartDestination(t *testing.T, root, node string, failAlpha bool) (*Authority, raft.Config) {
	t.Helper()
	cfg := localSnapshotAuthorityConfig(root)
	cfg.NodeID = node
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	alpha, beta := &localSnapshotTestDomain{failRestore: failAlpha}, &localSnapshotTestDomain{}
	for _, domain := range []struct {
		name string
		v    *localSnapshotTestDomain
	}{{"alpha", alpha}, {"beta", beta}} {
		if err = a.Register(domain.name, domain.v.apply); err != nil {
			_ = a.Close()
			t.Fatal(err)
		}
		if err = a.RegisterWatermark(domain.name, domain.v.watermark); err != nil {
			_ = a.Close()
			t.Fatal(err)
		}
		if err = a.RegisterSnapshotParticipant(domain.name, domain.v.participant()); err != nil {
			_ = a.Close()
			t.Fatal(err)
		}
	}
	rcfg := localSnapshotRaftConfig(root)
	rcfg.NodeID = node
	rcfg.Members = []raft.Member{{ID: "meta", Weight: 2, Priority: 10}, {ID: node, Weight: 1, Priority: 1}}
	rcfg.Call = func(context.Context, string, raft.Request) (raft.Response, error) {
		return raft.Response{}, errors.New("test Raft transport is offline")
	}
	if err = raft.Initialize(rcfg); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	return a, rcfg
}

func installLocalSnapshotRuntimeChunk(t *testing.T, node *raft.Node, clusterID, from string, snapshot raft.Snapshot) (raft.Response, error) {
	t.Helper()
	status := node.Status()
	payload := append([]byte(nil), snapshot.Payload...)
	return node.Handle(context.Background(), from, raft.Request{
		Operation: "install_snapshot", ClusterID: clusterID, ConfigHash: status.ConfigHash,
		NodeID: from, Term: snapshot.LastIncludedTerm,
		Snapshot: &raft.SnapshotInstall{
			Generation: snapshot.Generation, LastIncludedIndex: snapshot.LastIncludedIndex,
			LastIncludedTerm: snapshot.LastIncludedTerm, Commit: snapshot.LastIncludedIndex,
			Applied: snapshot.LastIncludedIndex, TotalBytes: int64(len(payload)),
			PayloadChecksum: testSnapshotBytesChecksum(payload), ChunkChecksum: testSnapshotBytesChecksum(payload),
			Data: payload,
		},
	})
}

func testSnapshotBytesChecksum(data []byte) string {
	sum := xxh3.Hash128(data).Bytes()
	return hex.EncodeToString(sum[:])
}

func TestRuntimeInstallSnapshotRequiresRestartAndPreservesPublishedCut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	snapshot, sourceInfo, _ := localSnapshotRestartSource(t, ctx)
	destination, raftCfg := openLocalSnapshotRestartDestination(t, t.TempDir(), "meta-destination", false)
	defer destination.Close()
	rcfg := raftCfg
	rcfg.RestoreSnapshot = destination.RestoreLocalSnapshot
	rcfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	node, err := raft.Open(rcfg)
	if err != nil {
		t.Fatal(err)
	}
	startCtx, stop := context.WithCancel(context.Background())
	defer stop()
	if err = node.Start(startCtx); err != nil {
		_ = node.Close()
		t.Fatal(err)
	}
	response, installErr := installLocalSnapshotRuntimeChunk(t, node, rcfg.ClusterID, sourceInfo.Authority.NodeID, snapshot)
	if !errors.Is(installErr, ErrSnapshotRestartRequired) {
		_ = node.Close()
		t.Fatalf("runtime install did not request restart: response=%+v err=%v", response, installErr)
	}
	state, ok := destination.SnapshotRestartRequired()
	if !ok || state.Generation != snapshot.Generation || state.LastIncludedIndex != snapshot.LastIncludedIndex ||
		state.LastIncludedTerm != snapshot.LastIncludedTerm || state.SourceNodeID != sourceInfo.Authority.NodeID ||
		state.DestinationNodeID != "meta-destination" || state.LocalCommitted != 0 || state.PayloadSHA256 == "" {
		t.Fatalf("restart state=%+v present=%t snapshot=%+v", state, ok, snapshot)
	}
	failedStatus := node.Status()
	if failedStatus.Ready || failedStatus.Error == "" || failedStatus.SnapshotGeneration != snapshot.Generation ||
		failedStatus.SnapshotIndex != snapshot.LastIncludedIndex || failedStatus.Commit != snapshot.LastIncludedIndex {
		t.Fatalf("failed install did not remain fail-closed at the published cut: %+v", failedStatus)
	}
	snapshotPath := filepath.Join(rcfg.Directory, "weighted-raft.snapshot")
	beforeClose, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if err = node.Close(); err != nil {
		t.Fatal(err)
	}
	afterClose, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(beforeClose, afterClose) {
		t.Fatal("failed native restore changed the durably published Raft snapshot")
	}
	reopenedCfg := raftCfg
	reopenedCfg.RestoreSnapshot = func(context.Context, raft.Snapshot) error { return nil }
	reopenedCfg.Apply = func(context.Context, uint64, uint64, []byte) error { return nil }
	reopened, err := raft.Open(reopenedCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedStatus := reopened.Status()
	if reopenedStatus.SnapshotGeneration != snapshot.Generation || reopenedStatus.SnapshotIndex != snapshot.LastIncludedIndex ||
		reopenedStatus.SnapshotTerm != snapshot.LastIncludedTerm || reopenedStatus.Commit != snapshot.LastIncludedIndex ||
		reopenedStatus.Applied != snapshot.LastIncludedIndex {
		t.Fatalf("reopened Raft hard state regressed: %+v", reopenedStatus)
	}
	pending, ok := reopened.PendingSnapshot()
	if !ok || !bytes.Equal(pending.Payload, snapshot.Payload) {
		t.Fatal("reopened Raft did not expose the exact published CPFSAUS1 payload")
	}
}

func TestRuntimeInstallSnapshotRestartClassificationFailClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	snapshot, _, sourceRoot := localSnapshotRestartSource(t, ctx)

	t.Run("bad-cpfsaus1", func(t *testing.T) {
		destination, _ := openLocalSnapshotRestartDestination(t, t.TempDir(), "meta-destination", false)
		defer destination.Close()
		bad := snapshot
		bad.Payload = append([]byte(nil), snapshot.Payload...)
		bad.Payload[len(bad.Payload)-1] ^= 0xff
		err := destination.RestoreLocalSnapshot(ctx, bad)
		if err == nil || errors.Is(err, ErrSnapshotRestartRequired) {
			t.Fatalf("corrupt CPFSAUS1 classification=%v", err)
		}
		if state, ok := destination.SnapshotRestartRequired(); ok {
			t.Fatalf("corrupt CPFSAUS1 set restart state: %+v", state)
		}
	})

	t.Run("destination-identity-mismatch", func(t *testing.T) {
		cfg := localSnapshotAuthorityConfig(t.TempDir())
		cfg.ClusterID = "different-cluster"
		a, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		err = a.RestoreLocalSnapshot(ctx, snapshot)
		if err == nil || errors.Is(err, ErrSnapshotRestartRequired) {
			t.Fatalf("identity mismatch classification=%v", err)
		}
		if state, ok := a.SnapshotRestartRequired(); ok {
			t.Fatalf("identity mismatch set restart state: %+v", state)
		}
	})

	t.Run("diverged-local-journal", func(t *testing.T) {
		directory := t.TempDir()
		destination := openLocalSnapshotNode(t, ctx, directory, true, false)
		defer destination.authority.Close()
		commitLocalSnapshotValue(t, ctx, destination.authority, "alpha", "different-one")
		commitLocalSnapshotValue(t, ctx, destination.authority, "beta", "different-two")
		commitLocalSnapshotValue(t, ctx, destination.authority, "alpha", "different-three")
		waitLocalSnapshotApplied(t, ctx, destination.authority, 3)
		err := destination.authority.RestoreLocalSnapshot(ctx, snapshot)
		if err == nil || errors.Is(err, ErrSnapshotRestartRequired) {
			t.Fatalf("diverged journal classification=%v", err)
		}
		if state, ok := destination.authority.SnapshotRestartRequired(); ok {
			t.Fatalf("diverged journal set restart state: %+v", state)
		}
	})

	t.Run("local-inspect-success-participant-failure", func(t *testing.T) {
		a, err := Open(localSnapshotAuthorityConfig(sourceRoot))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		if err = a.Register("alpha", func(context.Context, uint64, []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterWatermark("alpha", func(context.Context) (uint64, error) { return 3, nil }); err != nil {
			t.Fatal(err)
		}
		if err = a.Register("beta", func(context.Context, uint64, []byte) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterWatermark("beta", func(context.Context) (uint64, error) { return 2, nil }); err != nil {
			t.Fatal(err)
		}
		if _, err = a.InspectLocalSnapshot(ctx, snapshot); err != nil {
			t.Fatalf("fixture local inspection failed: %v", err)
		}
		alpha := &localSnapshotTestDomain{failRestore: true}
		beta := &localSnapshotTestDomain{}
		if err = a.RegisterSnapshotParticipant("alpha", alpha.participant()); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterSnapshotParticipant("beta", beta.participant()); err != nil {
			t.Fatal(err)
		}
		err = a.RestoreLocalSnapshot(ctx, snapshot)
		if err == nil || errors.Is(err, ErrSnapshotRestartRequired) {
			t.Fatalf("participant divergence classification=%v", err)
		}
		if state, ok := a.SnapshotRestartRequired(); ok {
			t.Fatalf("participant divergence set restart state: %+v", state)
		}
	})
}
