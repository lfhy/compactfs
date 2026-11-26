//go:build linux

package authority

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const authorityTargetRehearsalRootEnv = "COMPACTFS_AUTHORITY_TARGET_REHEARSAL_ROOT"

// TestHashiCorpTargetStateMaterializeRestartFailoverRollback is an opt-in
// operator rehearsal. It deliberately writes only below a caller-selected
// disk2/disk4 directory because the normal unit-test suite must remain fast
// and must not create a cluster in /tmp or touch a live volume.
func TestHashiCorpTargetStateMaterializeRestartFailoverRollback(t *testing.T) {
	base := strings.TrimSpace(os.Getenv(authorityTargetRehearsalRootEnv))
	if base == "" {
		t.Skip("set " + authorityTargetRehearsalRootEnv + " to an isolated disk2/disk4 directory")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	if !allowedAuthorityRehearsalRoot(base) {
		t.Fatalf("rehearsal root %q must be below /srv/compactfs-xfs/disk2 or disk4", base)
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(base, "compactfs-authority-target-rehearsal-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })

	authoritySource := filepath.Join(root, "legacy-authority")
	sourceConfig := engineTestConfig(authoritySource, pairedConsensusEngine)
	writeLegacyAuthorityDatabase(t, sourceConfig, "")
	if err := writeEngineIdentity(authoritySource, engineIdentityFor(pairedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := PlanAuthorityMigration(authoritySource, hashicorpConsensusEngine, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}

	ids := []string{"target-a", "target-b", "target-c"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	members := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		members[i] = hashicorpraft.Member{ID: id, Address: addresses[i]}
	}
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	for i, id := range ids {
		targetMembers[i] = HashiCorpTargetMember{
			NodeID: id, Address: addresses[i], PeerNodeID: "peer-" + id,
			Incarnation: "target-generation", Epoch: authorityManifest.Source.Epoch,
			CertificateFingerprint: tlsFixture.pins[id],
		}
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID,
		"target-rehearsal-group", 1, authorityManifest.Source.Epoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(root, "hashicorp-target.json")
	if err := PublishHashiCorpTargetManifest(manifestPath, target); err != nil {
		t.Fatal(err)
	}

	sources, destinations := make(map[string]string, len(ids)), make(map[string]string, len(ids))
	sourceProcesses := make(map[string]*authorityHCProcess, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		sourceRoot := filepath.Join(root, "source-state", id)
		sources[id] = filepath.Join(sourceRoot, hashicorpStateDirName)
		destinationRoot := filepath.Join(root, "target-state", id)
		destinations[id] = filepath.Join(destinationRoot, hashicorpStateDirName)
		if err := os.MkdirAll(sourceRoot, 0o700); err != nil {
			t.Fatal(err)
		}
		specs[i] = authorityHCProcessSpec{
			Directory: sourceRoot, ClusterID: target.ClusterID, NodeID: id,
			PeerNodeID: targetMembers[i].PeerNodeID, Incarnation: targetMembers[i].Incarnation,
			Epoch: target.Epoch, GroupID: target.GroupID, Generation: target.Generation,
			Bind: addresses[i], Advertise: addresses[i], Members: members,
			listener: listeners[i],
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
		}
		sourceProcesses[id] = startAuthorityHCProcess(t, specs[i])
	}

	leader := waitAuthorityHCLeader(t, sourceProcesses, 40*time.Second)
	commands := []authorityHCRequest{
		{ID: 700, Op: "transact", Domain: "namespace", Payload: `{"key":"rehearsal-root","value":"created"}`},
		{ID: 701, Op: "transact", Domain: "inode-attributes", Payload: `{"key":"rehearsal-inode","value":"mode=0644,size=0"}`},
	}
	for _, command := range commands {
		response := mustAuthorityHCCall(t, leader, command)
		if response.Error != "" || response.Result == nil {
			t.Fatalf("source command failed: %+v", response)
		}
	}
	if response := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 702, Op: "snapshot"}); response.Error != "" {
		t.Fatalf("source snapshot failed: %+v", response)
	}
	sourceCut := mustAuthorityHCStatus(t, leader).Status
	last, sourceHead := sourceCut.Last, sourceCut.HeadHash
	waitAuthorityHCConverged(t, sourceProcesses, last, 30*time.Second)
	for _, process := range sourceProcesses {
		process.kill()
	}

	sourceInventory, err := InspectHashiCorpTargetState(target, sources, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	sourceInventoryPath := filepath.Join(root, "source-inventory.json")
	writeCanonicalTargetInventory(t, sourceInventoryPath, sourceInventory)
	destinationInventoryPath := filepath.Join(root, "destination-inventory.json")
	if _, err := ExecuteHashiCorpTargetStateMigration(manifestPath, sourceInventoryPath, sources, destinations, destinationInventoryPath); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, sourceInventory, sources); err != nil {
		t.Fatalf("source inventory validation: %v", err)
	}
	destinationInventory, err := LoadHashiCorpTargetStateInventory(destinationInventoryPath, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpTargetState(target, destinationInventory, destinations); err != nil {
		t.Fatalf("destination inventory validation: %v", err)
	}

	targetProcesses := make(map[string]*authorityHCProcess, len(ids))
	for i, id := range ids {
		targetSpec := specs[i]
		targetSpec.Directory = filepath.Dir(destinations[id])
		targetProcesses[id] = startAuthorityHCProcess(t, targetSpec)
	}
	targetLeader := waitAuthorityHCLeader(t, targetProcesses, 40*time.Second)
	targetStatus := mustAuthorityHCStatus(t, targetLeader)
	if targetStatus.Status.Last != last || targetStatus.Status.HeadHash != sourceHead {
		t.Fatalf("materialized target cut=%+v source last=%d head=%s", targetStatus.Status, last, sourceHead)
	}
	oldTerm, oldLeaderID := targetStatus.HashiCorp.Term, targetLeader.spec.NodeID
	targetLeader.kill()
	delete(targetProcesses, oldLeaderID)
	replacement := waitAuthorityHCLeader(t, targetProcesses, 50*time.Second)
	replacementStatus := mustAuthorityHCStatus(t, replacement)
	if replacementStatus.HashiCorp.Term <= oldTerm {
		t.Fatalf("replacement term %d did not advance past %d", replacementStatus.HashiCorp.Term, oldTerm)
	}
	for _, process := range targetProcesses {
		process.kill()
	}

	// Raft persists election metadata while the target is serving, so produce a
	// post-run inventory before rollback instead of pretending the pre-start
	// digest still describes the opened stores.
	postRunInventory, err := InspectHashiCorpTargetState(target, destinations, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	postRunInventoryPath := filepath.Join(root, "post-run-inventory.json")
	writeCanonicalTargetInventory(t, postRunInventoryPath, postRunInventory)
	quarantine := filepath.Join(root, "quarantine")
	if err := RollbackHashiCorpTargetStateMigration(manifestPath, postRunInventoryPath, destinations, quarantine); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := os.Stat(destinations[id]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination %s remains after rollback: %v", id, err)
		}
		if _, err := os.Stat(filepath.Join(quarantine, hashicorpStateNodeSuffix(id))); err != nil {
			t.Fatalf("quarantine %s missing: %v", id, err)
		}
	}
}

func allowedAuthorityRehearsalRoot(path string) bool {
	path = filepath.Clean(path)
	for _, base := range []string{"/srv/compactfs-xfs/disk2", "/srv/compactfs-xfs/disk4"} {
		base = filepath.Clean(base)
		if path == base || strings.HasPrefix(path, base+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func writeCanonicalTargetInventory(t *testing.T, path string, inventory HashiCorpTargetStateInventory) {
	t.Helper()
	raw, err := json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(fmt.Errorf("write inventory %s: %w", path, err))
	}
}
