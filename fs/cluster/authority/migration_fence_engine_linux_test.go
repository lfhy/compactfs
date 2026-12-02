//go:build linux

package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	upstreamraft "github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

func newWeightedFenceEngineFixture(t *testing.T, capabilities []raft.Capability) (*Authority, Config, raft.Config) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "s")
	cfg := Config{Directory: directory, ClusterID: "fence-engine", NodeID: "source", PeerNodeID: "raft:fence-engine",
		Incarnation: "source-generation", Epoch: 9, Role: Leader, Weighted: true, ReplicationTimeout: time.Second}
	raftConfig := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: cfg.ClusterID, NodeID: cfg.NodeID,
		Members: []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 1}}, ElectionTimeout: 100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, Capabilities: capabilities}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	a := reopenWeightedFenceEngineFixture(t, cfg, raftConfig, true)
	t.Cleanup(func() { _ = a.Close() })
	return a, cfg, raftConfig
}

func reopenWeightedFenceEngineFixture(t *testing.T, cfg Config, raftConfig raft.Config, active bool) *Authority {
	t.Helper()
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerLiveWeightedSeedDomains(t, a, cfg.Directory)
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := a.Status(); s.Role == Leader && (!active || s.Active) {
			return a
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = a.Close()
	t.Fatal("weighted source did not reach expected leader state")
	return nil
}

func weightedEngineFence(a *Authority) MigrationFence {
	s := a.Status()
	return MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Source: MigrationCut{Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1, ClusterID: s.ClusterID, NodeID: s.NodeID,
			Incarnation: s.Incarnation, Epoch: s.Epoch, Last: s.Last, Committed: s.Committed, Applied: s.Applied, HeadHash: s.HeadHash}}
}

func fenceEngineTxID(t *testing.T, a *Authority) int {
	t.Helper()
	var id int
	if err := a.db.View(func(tx *bolt.Tx) error { id = tx.ID(); return nil }); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestMigrationFenceWeightedSourceHashiCorpTargetReceiptReopen(t *testing.T) {
	a, cfg, raftConfig := newWeightedFenceEngineFixture(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, domain := range []string{"namespace", "inode-attributes", "writer-lease"} {
		if _, err := a.Commit(ctx, domain, []byte(`{"key":"source","value":"durable"}`)); err != nil {
			t.Fatal(err)
		}
	}
	payload, err := a.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	manifest := migrationManifestForSnapshotImage(t, image)
	fence := weightedEngineFence(a)
	fence.AuthorityMigrationID = manifest.MigrationID
	membership, err := a.CaptureWeightedSourceMembershipEvidence(ctx, manifest, fence.MigrationID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := a.InstallMigrationFence(ctx, fence); err != nil {
		t.Fatalf("weighted source must fence for HashiCorp target: %v", err)
	}
	if err := a.InstallMigrationFence(ctx, fence); err != nil {
		t.Fatalf("exact retry: %v", err)
	}
	if err := a.Check(ctx); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced check: %v", err)
	}
	if _, err := a.Commit(ctx, "namespace", []byte(`{"key":"forbidden","value":"no"}`)); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("fenced mutation: %v", err)
	}
	if _, err := a.CreateLocalSnapshot(ctx); err != nil {
		t.Fatalf("source fenced snapshot: %v", err)
	}
	control, err := a.migrationFenceSnapshotControl(fence)
	if err != nil {
		t.Fatal(err)
	}
	if control.Engine != EngineWeightedRaft {
		t.Fatalf("control owner=%s", control.Engine)
	}
	if err := a.validateSnapshotFenceRestore(&fence, control, a.Status()); err != nil {
		t.Fatalf("source snapshot owner: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	durable, err := ReadMigrationFence(cfg.Directory, fence.MigrationID)
	if err != nil || durable != fence {
		t.Fatalf("durable unchanged fence=%+v err=%v", durable, err)
	}
	if err := ValidateHashiCorpAuthoritySeedSourceFence(durable, manifest); err != nil {
		t.Fatalf("seed consumes actual durable fence: %v", err)
	}
	members := targetManifestMembers()
	for i := range members {
		members[i].Epoch = image.SourceEpoch
		members[i].Incarnation = image.SourceIncarnation
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "target", 2, image.SourceEpoch, members, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := newAuthoritySnapshotImageArtifact(manifest, payload, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	var domains []AuthorityConversionDomain
	for _, d := range image.Domains {
		sum := sha256.Sum256(d.Payload)
		domains = append(domains, AuthorityConversionDomain{Domain: d.Domain, Applied: d.Applied, Bytes: int64(len(d.Payload)), Mode: 0600, SHA256: hex.EncodeToString(sum[:])})
	}
	receipt, err := NewAuthorityConversionReceipt(manifest, durable, membership, artifact, image, strings.Repeat("d", 64), domains, target, time.Now())
	if err != nil {
		t.Fatalf("receipt consumes unmodified installed fence: %v", err)
	}
	if err := ValidateAuthorityConversionReceipt(receipt, manifest, durable, membership, artifact, image, strings.Repeat("d", 64), domains, target); err != nil {
		t.Fatal(err)
	}
	reopened := reopenWeightedFenceEngineFixture(t, cfg, raftConfig, false)
	defer reopened.Close()
	if err := reopened.Check(ctx); !errors.Is(err, ErrMigrationFenced) {
		t.Fatalf("reopened fence: %v", err)
	}
	if err := reopened.InstallMigrationFence(ctx, durable); err != nil {
		t.Fatalf("reopened retry: %v", err)
	}
	if err := reopened.ClearMigrationFence(ctx, durable.MigrationID); err != nil {
		t.Fatal(err)
	}
	waitWeightedSeedActive(t, reopened)
	if _, err := reopened.Commit(ctx, "namespace", []byte(`{"key":"after-clear","value":"accepted"}`)); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationFenceFreshSourceEngineMismatchNoWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*MigrationFence)
	}{
		{"wrong source", func(f *MigrationFence) {
			f.Source.Engine = EngineHashiCorpRaft
			f.Destination.Engine = EngineWeightedRaft
		}},
		{"source version", func(f *MigrationFence) { f.Source.EngineVersion++ }},
		{"unknown source", func(f *MigrationFence) { f.Source.Engine = "unknown" }},
		{"target version", func(f *MigrationFence) { f.Destination.Version++ }},
		{"unknown target", func(f *MigrationFence) { f.Destination.Engine = "unknown" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, _ := newWeightedFenceEngineFixture(t, nil)
			fence := weightedEngineFence(a)
			tc.edit(&fence)
			before, txID := a.Status(), fenceEngineTxID(t, a)
			if err := a.InstallMigrationFence(context.Background(), fence); err == nil {
				t.Fatal("invalid engine accepted")
			}
			if _, ok := a.MigrationFence(); ok {
				t.Fatal("invalid engine published fence")
			}
			if after := a.Status(); !after.Active || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
				t.Fatalf("source admission changed: %+v", after)
			}
			if after := fenceEngineTxID(t, a); after != txID {
				t.Fatalf("invalid engine wrote native db: %d -> %d", txID, after)
			}
		})
	}
}

func TestMigrationFenceCrossEngineRequiresNewCapabilityOnlyForCrossEngine(t *testing.T) {
	// Preserve an explicit incompatible advertisement instead of silently
	// upgrading it in addWeightedAuthorityCapabilities. This models a voter
	// that still lacks the exact cross-engine restore contract.
	a, _, _ := newWeightedFenceEngineFixture(t, []raft.Capability{{Name: "compactfs.authority.migration-fence-cross-engine", Version: 2}})
	fence := weightedEngineFence(a)
	txID := fenceEngineTxID(t, a)
	if err := a.InstallMigrationFence(context.Background(), fence); !errors.Is(err, ErrNotReady) {
		t.Fatalf("cross-engine capability gate: %v", err)
	}
	if _, ok := a.MigrationFence(); ok {
		t.Fatal("unsupported cross-engine fence published")
	}
	if !a.Status().Active {
		t.Fatal("definite capability refusal retired source")
	}
	if after := fenceEngineTxID(t, a); after != txID {
		t.Fatalf("capability refusal wrote native db: %d -> %d", txID, after)
	}
	fence.Destination = MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatalf("same-engine v1 compatibility: %v", err)
	}
}

func TestMigrationFenceSnapshotControlEngineLanes(t *testing.T) {
	a, _, _ := newWeightedFenceEngineFixture(t, nil)
	fence := weightedEngineFence(a)
	if err := a.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	control, err := a.migrationFenceSnapshotControl(fence)
	if err != nil {
		t.Fatal(err)
	}
	status := a.Status()
	if err := a.validateSnapshotFenceRestore(&fence, control, status); err != nil {
		t.Fatalf("source-owner restore: %v", err)
	}
	targetStatus := status
	targetStatus.Consensus = string(EngineHashiCorpRaft)
	if err := a.validateSnapshotFenceRestore(&fence, control, targetStatus); err != nil {
		t.Fatalf("explicit target restore: %v", err)
	}
	legacyControl := *control
	legacyControl.Engine = EngineHashiCorpRaft
	if err := a.validateSnapshotFenceRestore(&fence, &legacyControl, targetStatus); err != nil {
		t.Fatalf("legacy target-owner restore: %v", err)
	}
	for _, tc := range []struct {
		name    string
		edit    func(*SnapshotFenceControl)
		missing bool
	}{
		{name: "missing control", missing: true},
		{name: "unrelated paired owner", edit: func(c *SnapshotFenceControl) { c.Engine = EnginePairedAuthority }},
		{name: "unknown owner", edit: func(c *SnapshotFenceControl) { c.Engine = "unknown" }},
		{name: "owner version", edit: func(c *SnapshotFenceControl) { c.EngineVersion++ }},
		{name: "digest", edit: func(c *SnapshotFenceControl) { c.FenceSHA256 = strings.Repeat("0", 64) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := *control
			if tc.edit != nil {
				tc.edit(&bad)
			}
			supplied := &bad
			if tc.missing {
				supplied = nil
			}
			txID := fenceEngineTxID(t, a)
			if err := a.validateSnapshotFenceRestore(&fence, supplied, status); err == nil {
				t.Fatal("invalid snapshot control accepted")
			}
			if err := a.persistSnapshotFence(&fence, supplied, status); err == nil {
				t.Fatal("invalid snapshot control persisted")
			}
			if after := fenceEngineTxID(t, a); after != txID {
				t.Fatalf("snapshot refusal wrote native db: %d -> %d", txID, after)
			}
		})
	}
	pairedStatus := status
	pairedStatus.Consensus = ""
	if err := a.validateSnapshotFenceRestore(&fence, control, pairedStatus); err == nil {
		t.Fatal("snapshot accepted by unrelated local paired engine")
	}
}

func TestMigrationFenceSnapshotOwnerRestoreBeforeNative(t *testing.T) {
	source, _, _, sourceHooks := openRaftFSMNode(t, t.TempDir())
	if _, err := raftFSMApply(t, sourceHooks, raftFSMCommandLog(t, source, 7, 2, "alpha", "durable")); err != nil {
		t.Fatal(err)
	}
	fence := weightedEngineFence(source)
	command, err := encodeMigrationFenceCommand(migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raftFSMApply(t, sourceHooks, &upstreamraft.Log{Index: 8, Term: 2, Type: upstreamraft.LogCommand, Data: command}); err != nil {
		t.Fatal(err)
	}
	payload, err := sourceHooks.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	target, alpha, beta, targetHooks := openRaftFSMNode(t, t.TempDir())
	meta := hashicorpraft.SnapshotMeta{AppliedIndex: 8, AppliedTerm: 2}
	if err := targetHooks.Restore(context.Background(), meta, payload); err != nil {
		t.Fatalf("source owner restore with different destination: %v", err)
	}
	if got, ok := target.MigrationFence(); !ok || got != fence {
		t.Fatalf("source owner lost fence: %+v present=%t", got, ok)
	}
	alpha.mu.Lock()
	alphaRestores := alpha.restores
	alpha.mu.Unlock()
	beta.mu.Lock()
	betaRestores := beta.restores
	beta.mu.Unlock()
	if alphaRestores != 1 || betaRestores != 1 {
		t.Fatalf("source native restore counts: alpha=%d beta=%d", alphaRestores, betaRestores)
	}
	image, err := DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	image.Fence.Source.Engine = EnginePairedAuthority
	image.FenceControl.Engine = EnginePairedAuthority
	image.FenceControl.FenceSHA256, err = migrationFenceDigest(*image.Fence)
	if err != nil {
		t.Fatal(err)
	}
	unrelated, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	rejected, rejectedAlpha, rejectedBeta, rejectedHooks := openRaftFSMNode(t, t.TempDir())
	before := fenceEngineTxID(t, rejected)
	if err := rejectedHooks.Restore(context.Background(), meta, unrelated); err == nil {
		t.Fatal("unrelated local engine accepted snapshot")
	}
	rejectedAlpha.mu.Lock()
	alphaRestores = rejectedAlpha.restores
	rejectedAlpha.mu.Unlock()
	rejectedBeta.mu.Lock()
	betaRestores = rejectedBeta.restores
	rejectedBeta.mu.Unlock()
	if alphaRestores != 0 || betaRestores != 0 {
		t.Fatalf("engine refusal followed native restore: alpha=%d beta=%d", alphaRestores, betaRestores)
	}
	if after := fenceEngineTxID(t, rejected); after != before {
		t.Fatalf("engine refusal wrote authority DB: %d -> %d", before, after)
	}
}
