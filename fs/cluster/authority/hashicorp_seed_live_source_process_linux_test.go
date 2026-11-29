//go:build linux

package authority

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

// TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource closes the gap
// between the real weighted source evidence path and the existing three-member
// Node.Start regression. The source fence and membership sidecar come from a
// running weighted Authority; the resulting per-member seed is then opened by
// real mTLS child processes and exercised through failover.
func TestPrepareHashiCorpAuthoritySeedFromLiveWeightedSource(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	source := filepath.Join(root, "source")
	const (
		clusterID   = "live-weighted-seed"
		nodeID      = "weighted-source"
		incarnation = "live-weighted-generation"
	)
	cfg := Config{Directory: source, ClusterID: clusterID, NodeID: nodeID, PeerNodeID: "raft:" + clusterID,
		Incarnation: incarnation, Epoch: 23, Role: Leader, Weighted: true, ReplicationTimeout: time.Second}
	sourceAuthority, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerLiveWeightedSeedDomains(t, sourceAuthority, source)
	raftConfig := raft.Config{Directory: filepath.Join(source, "raft"), ClusterID: clusterID, NodeID: nodeID,
		Members: []raft.Member{{ID: nodeID, Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err := sourceAuthority.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitWeightedSeedActive(t, sourceAuthority)
	for _, command := range []struct {
		domain string
		key    string
		value  string
	}{
		{domain: "namespace", key: "namespace:root", value: "created"},
		{domain: "inode-attributes", key: "inode:1", value: "mode=0644,size=0"},
		{domain: "writer-lease", key: "writer:lease-1", value: "epoch=23,fence=9,ttl=30s"},
	} {
		payload, marshalErr := json.Marshal(authorityHCValue{Key: command.key, Value: command.value})
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if _, commitErr := sourceAuthority.Commit(context.Background(), command.domain, payload); commitErr != nil {
			t.Fatal(commitErr)
		}
	}
	waitWeightedSeedApplied(t, sourceAuthority, 3)
	image, err := sourceAuthority.CaptureAuthoritySnapshotImage(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := sourceAuthority.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := PlanAuthorityMigrationTo(source, EngineHashiCorpRaft, time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}

	// Reopen the real weighted source before installing the fence, exactly as
	// the operator sequence does after planning the migration.
	sourceAuthority, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registerLiveWeightedSeedDomains(t, sourceAuthority, source)
	if err := sourceAuthority.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitWeightedSeedActive(t, sourceAuthority)
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorityMigrationID: manifest.MigrationID,
		NativeMigrationID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Destination: MigrationEngine{Engine: EngineWeightedRaft, Version: EngineVersionV1}, Source: manifest.Source}
	evidence, err := sourceAuthority.CaptureWeightedSourceMembershipEvidence(context.Background(), manifest, fence.MigrationID, time.Date(2026, 11, 29, 14, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	membershipPath := filepath.Join(source, "membership.json")
	if err := PublishWeightedSourceMembershipEvidence(membershipPath, manifest, evidence); err != nil {
		t.Fatal(err)
	}
	if err := sourceAuthority.InstallMigrationFence(context.Background(), fence); err != nil {
		t.Fatal(err)
	}
	if err := sourceAuthority.Close(); err != nil {
		t.Fatal(err)
	}

	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDir, manifest, image, time.Date(2026, 11, 29, 14, 0, 2, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	ids := []string{"authority-1", "authority-2", "authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	runtimeMembers := make([]hashicorpraft.Member, len(ids))
	destinations := make(map[string]string, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		addresses[i] = listeners[i].Addr().String()
		targetMembers[i] = HashiCorpTargetMember{NodeID: id, Address: addresses[i], PeerNodeID: "raft:" + id,
			Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, CertificateFingerprint: tlsFixture.pins[id]}
		runtimeMembers[i] = hashicorpraft.Member{ID: id, Address: addresses[i]}
		memberRoot := filepath.Join(root, id)
		destinations[id] = filepath.Join(memberRoot, hashicorpStateDirName)
		specs[i] = authorityHCProcessSpec{Directory: memberRoot, ClusterID: manifest.Source.ClusterID, NodeID: id,
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			GroupID: "live-weighted-seed-group", Generation: 4, Bind: addresses[i], Advertise: addresses[i], Members: runtimeMembers,
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"), CAFile: tlsFixture.caFile, Peers: tlsFixture.pins, listener: listeners[i]}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "live-weighted-seed-group", 4, manifest.Source.Epoch, targetMembers, time.Date(2026, 11, 29, 14, 0, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target,
		SourceDirectory: source, SourceFenceID: fence.MigrationID, SourceMembershipPath: membershipPath, ImageDir: imageDir,
		Destinations: destinations, Quarantine: filepath.Join(root, "quarantine"), Inventory: filepath.Join(root, "inventory.json")})
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Members) != len(ids) {
		t.Fatalf("seed inventory members=%d want=%d", len(inventory.Members), len(ids))
	}
	for _, member := range target.Members {
		if _, err := inspectHashiCorpAuthoritySeedMember(target, member, destinations[member.NodeID]); err != nil {
			t.Fatalf("seed member %s: %v", member.NodeID, err)
		}
	}

	processes := make(map[string]*authorityHCProcess, len(specs))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied, 40*time.Second)
	for _, spec := range specs {
		response := mustAuthorityHCStatus(t, processes[spec.NodeID])
		if response.Status.ClusterID != target.ClusterID || response.Status.NodeID != spec.NodeID || response.Status.PeerNodeID != spec.PeerNodeID || response.Status.Incarnation != spec.Incarnation || response.Status.Epoch != spec.Epoch || response.HashiCorp.ClusterID != target.ClusterID || response.HashiCorp.NodeID != spec.NodeID {
			t.Fatalf("member %s identity mismatch: authority=%+v hashicorp=%+v", spec.NodeID, response.Status, response.HashiCorp)
		}
		assertAuthorityHCDomains(t, processes[spec.NodeID], manifest.Source.Applied, map[string]uint64{"namespace": 1, "inode-attributes": 2, "writer-lease": 3}, true)
	}
	appendResult := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 801, Op: "transact", Domain: "namespace", Payload: `{"key":"namespace:live-source","value":"accepted"}`})
	if appendResult.Error != "" || appendResult.Result == nil || appendResult.Result.Sequence != manifest.Source.Applied+1 {
		t.Fatalf("post-seed append failed: %+v", appendResult)
	}
	waitAuthorityHCNetNSSubset(t, processes, manifest.Source.Applied+1, 30*time.Second)
	oldID, oldTerm := leader.spec.NodeID, mustAuthorityHCStatus(t, leader).HashiCorp.Term
	leader.kill()
	delete(processes, oldID)
	replacement := waitAuthorityHCLeader(t, processes, 50*time.Second)
	if status := mustAuthorityHCStatus(t, replacement); status.HashiCorp.Term <= oldTerm {
		t.Fatalf("replacement term=%d want>%d", status.HashiCorp.Term, oldTerm)
	}
	failoverResult := mustAuthorityHCCall(t, replacement, authorityHCRequest{ID: 802, Op: "transact", Domain: "writer-lease", Payload: `{"key":"writer:live-failover","value":"accepted"}`})
	if failoverResult.Error != "" || failoverResult.Result == nil || failoverResult.Result.Sequence != manifest.Source.Applied+2 {
		t.Fatalf("post-failover append failed: %+v", failoverResult)
	}
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+2, 40*time.Second)
}

func registerLiveWeightedSeedDomains(t *testing.T, a *Authority, directory string) {
	t.Helper()
	for _, domain := range []string{"namespace", "inode-attributes", "writer-lease"} {
		state, err := newAuthorityHCDomain(directory, domain)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Register(domain, state.apply); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark(domain, state.watermark); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterSnapshotParticipant(domain, state.participant()); err != nil {
			t.Fatal(err)
		}
	}
}

func waitWeightedSeedActive(t *testing.T, a *Authority) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !a.Status().Active && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !a.Status().Active {
		t.Fatalf("weighted source did not activate: %+v", a.Status())
	}
}

func waitWeightedSeedApplied(t *testing.T, a *Authority, sequence uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for a.Status().Applied != sequence && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if status := a.Status(); status.Applied != sequence {
		t.Fatalf("weighted source applied=%d want=%d: %+v", status.Applied, sequence, status)
	}
}
