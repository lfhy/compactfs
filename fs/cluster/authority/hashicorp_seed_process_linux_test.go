//go:build linux

package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	bolt "go.etcd.io/bbolt"
)

// TestPrepareHashiCorpAuthoritySeedStartsThreeMembers exercises the seeded
// same-host process path: a CPFSAIM1 image is materialized into three fresh
// static member directories, real helper processes restore it, elect a leader,
// read the imported domains, and continue the journal after leader SIGKILL.
// This is loopback process evidence only; it does not qualify cross-host,
// power-loss recovery, or production operator fencing.
func TestPrepareHashiCorpAuthoritySeedStartsThreeMembers(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	manifest, imagePayload := seedProcessMigrationImage(t)
	imageDirectory := filepath.Join(root, "image")
	if err := os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, imagePayload, time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, manifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, manifest, sourceFenceID)
	membership, err := LoadWeightedSourceMembershipEvidence(sourceMembershipPath, manifest)
	if err != nil {
		t.Fatal(err)
	}
	image, err := DecodeAuthoritySnapshotImage(imagePayload)
	if err != nil {
		t.Fatal(err)
	}
	seedHashiCorpRootSetSource(t, sourceDirectory, manifest, image)

	ids := []string{"authority-1", "authority-2", "authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	runtimeMembers := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		targetMembers[i] = HashiCorpTargetMember{
			NodeID: id, Address: addresses[i], PeerNodeID: "raft:" + id,
			Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			CertificateFingerprint: tlsFixture.pins[id],
		}
		runtimeMembers[i] = hashicorpraft.Member{ID: id, Address: addresses[i]}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "authority-hashicorp-seed-group", 4, manifest.Source.Epoch, targetMembers, time.Date(2026, 11, 29, 8, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	nativeDomains := make([]AuthorityConversionDomain, 0, len(image.DomainApplied))
	domainNames := make([]string, 0, len(image.DomainApplied))
	for domain := range image.DomainApplied {
		domainNames = append(domainNames, domain)
	}
	sort.Strings(domainNames)
	for _, domain := range domainNames {
		nativeDomains = append(nativeDomains, AuthorityConversionDomain{Domain: domain, Applied: image.DomainApplied[domain], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("a", 64)})
	}
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: sourceFenceID, AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("b", 32),
		Destination: manifest.Destination, Source: manifest.Source}
	receipt, err := NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, strings.Repeat("c", 64), nativeDomains, target, time.Date(2026, 11, 29, 8, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}
	memberDirectories := make(map[string]string, len(ids))
	memberRoots := make(map[string]string, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		directory := filepath.Join(root, id)
		memberRoots[id] = directory
		memberDirectories[id] = filepath.Join(directory, hashicorpStateDirName)
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: manifest.Source.ClusterID, NodeID: id,
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			GroupID: target.GroupID, Generation: target.Generation,
			Bind: addresses[i], Advertise: addresses[i], Members: runtimeMembers,
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins, listener: listeners[i],
		}
	}
	if err := PrepareHashiCorpAuthorityRootSet(sourceDirectory, target, memberRoots, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, manifest, memberRoots); err != nil {
		t.Fatal(err)
	}
	inventoryPath := filepath.Join(root, "seed-inventory.json")
	inventory, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{
		Authority: manifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID, SourceMembershipPath: sourceMembershipPath,
		ConversionReceiptPath: receiptPath,
		ImageDir:              imageDirectory, Destinations: memberDirectories,
		Quarantine: filepath.Join(root, "quarantine"), Inventory: inventoryPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Members) != len(ids) {
		t.Fatalf("seed inventory members=%d want=%d", len(inventory.Members), len(ids))
	}
	for _, member := range target.Members {
		if _, err := inspectHashiCorpAuthoritySeedMember(target, member, memberDirectories[member.NodeID]); err != nil {
			t.Fatalf("seed member %s: %v", member.NodeID, err)
		}
	}

	processes := make(map[string]*authorityHCProcess, len(specs))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	if head := waitAuthorityHCConverged(t, processes, manifest.Source.Applied, 40*time.Second); head == "" {
		t.Fatal("seeded cluster did not converge imported cut")
	}
	for _, member := range target.Members {
		if _, err := inspectHashiCorpTargetStateMember(target, member, memberDirectories[member.NodeID]); err != nil {
			t.Fatalf("member %s did not publish complete bootstrap marker: %v", member.NodeID, err)
		}
	}
	for id, process := range processes {
		response := mustAuthorityHCStatus(t, process)
		if response.Status.Last != manifest.Source.Applied || response.HashiCorp.State == "" {
			t.Fatalf("member %s did not restore seeded cut: %+v", id, response)
		}
		assertAuthorityHCDomains(t, process, manifest.Source.Applied, map[string]uint64{
			"namespace": 1, "inode-attributes": 2, "writer-lease": 3,
		}, true)
	}
	seeded := mustAuthorityHCStatus(t, leader)
	if seeded.Values["namespace/namespace:root"] != "created" || seeded.Values["writer-lease/writer:lease-1"] != "epoch=9,fence=7,ttl=30s" {
		t.Fatalf("seeded domain values were not restored: %+v", seeded.Values)
	}
	completedInventory, err := InspectHashiCorpTargetState(target, memberDirectories, time.Date(2026, 11, 29, 8, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	completedInventoryPath := filepath.Join(root, "completed-inventory.json")
	if err := PublishHashiCorpTargetStateInventory(completedInventoryPath, target, completedInventory); err != nil {
		t.Fatal(err)
	}
	for _, spec := range specs {
		if err := PublishHashiCorpConversionEvidence(spec.Directory, manifest, target, receiptPath, completedInventoryPath); err != nil {
			t.Fatalf("promote conversion evidence for %s: %v", spec.NodeID, err)
		}
	}
	for _, process := range processes {
		process.kill()
	}
	processes = make(map[string]*authorityHCProcess, len(specs))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader = waitAuthorityHCLeader(t, processes, 40*time.Second)
	if head := waitAuthorityHCConverged(t, processes, manifest.Source.Applied, 40*time.Second); head == "" {
		t.Fatal("receipt-gated cluster did not converge after cold reopen")
	}

	appendResult := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 701, Op: "transact", Domain: "namespace", Payload: `{"key":"namespace:post-seed","value":"written"}`})
	if appendResult.Error != "" || appendResult.Result == nil || appendResult.Result.Sequence != manifest.Source.Applied+1 {
		t.Fatalf("post-seed append failed: %+v", appendResult)
	}
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+1, 40*time.Second)
	// The receipt still records the original source cut.  Reopen one member
	// after this legitimate post-cut write; completed bootstrap must use static
	// receipt evidence and permit the member to catch up instead of comparing
	// the advanced journal to the historical cut.
	restartID := specs[0].NodeID
	if restartID == leader.spec.NodeID {
		restartID = specs[1].NodeID
	}
	processes[restartID].kill()
	delete(processes, restartID)
	processes[restartID] = startAuthorityHCProcess(t, specs[indexOfAuthorityHC(specs, restartID)])
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+1, 40*time.Second)
	oldLeaderID, oldTerm := leader.spec.NodeID, mustAuthorityHCStatus(t, leader).HashiCorp.Term
	leader.kill()
	delete(processes, oldLeaderID)
	newLeader := waitAuthorityHCLeader(t, processes, 50*time.Second)
	newStatus := mustAuthorityHCStatus(t, newLeader)
	if newStatus.HashiCorp.Term <= oldTerm {
		t.Fatalf("leader failover term=%d want>%d", newStatus.HashiCorp.Term, oldTerm)
	}
	failoverResult := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 702, Op: "transact", Domain: "writer-lease", Payload: `{"key":"writer:after-seed-failover","value":"accepted"}`})
	if failoverResult.Error != "" || failoverResult.Result == nil || failoverResult.Result.Sequence != manifest.Source.Applied+2 {
		t.Fatalf("post-failover append failed: %+v", failoverResult)
	}
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+2, 40*time.Second)
}

// TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback drives the
// first-start hold through real three-process TCP/mTLS helpers.  The target
// Authority databases intentionally remain fresh: Node.Start restores the
// CPFSAIM1 image, then the coordinator publishes completed inventory and
// releases activation.  A later write and cold reopen prove that only the
// first activation compares the live cut with the receipt.  This is
// loopback-only evidence and is opt-in because it creates three subprocesses.
func TestPrepareHashiCorpAuthoritySeedFirstStartActivationReadback(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	base := strings.TrimSpace(os.Getenv("COMPACTFS_AUTHORITY_FIRST_START_ROOT"))
	if base == "" {
		t.Skip("set COMPACTFS_AUTHORITY_FIRST_START_ROOT below /srv/compactfs-xfs/disk2 or disk4")
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	if !allowedAuthorityRehearsalRoot(base) {
		t.Fatalf("first-start root %q must be below /srv/compactfs-xfs/disk2 or disk4", base)
	}
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(base, "compactfs-authority-first-start-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("retaining failed first-start runtime roots at %s", root)
			return
		}
		_ = os.RemoveAll(root)
	})

	manifest, imagePayload := seedProcessMigrationImage(t)
	image, err := DecodeAuthoritySnapshotImage(imagePayload)
	if err != nil {
		t.Fatal(err)
	}
	imageDirectory := filepath.Join(root, "image")
	if err := os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, imagePayload, time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sourceDirectory := filepath.Join(root, "source")
	seedHashiCorpRootSetSource(t, sourceDirectory, manifest, image)
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, manifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, manifest, sourceFenceID)
	membership, err := LoadWeightedSourceMembershipEvidence(sourceMembershipPath, manifest)
	if err != nil {
		t.Fatal(err)
	}

	ids := []string{"authority-1", "authority-2", "authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	runtimeMembers := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		targetMembers[i] = HashiCorpTargetMember{NodeID: id, Address: addresses[i], PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, CertificateFingerprint: tlsFixture.pins[id]}
		runtimeMembers[i] = hashicorpraft.Member{ID: id, Address: addresses[i]}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "authority-hashicorp-first-start", 4, manifest.Source.Epoch, targetMembers, time.Date(2026, 12, 1, 2, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	nativeDomains := make([]AuthorityConversionDomain, 0, len(image.DomainApplied))
	for _, domain := range []string{"inode-attributes", "namespace", "writer-lease"} {
		nativeDomains = append(nativeDomains, AuthorityConversionDomain{Domain: domain, Applied: image.DomainApplied[domain], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("a", 64)})
	}
	fence := MigrationFence{Format: migrationFenceFormat, FormatVersion: migrationFenceVersion, MigrationID: sourceFenceID, AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("b", 32), Destination: manifest.Destination, Source: manifest.Source}
	receipt, err := NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, strings.Repeat("c", 64), nativeDomains, target, time.Date(2026, 12, 1, 2, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}

	memberRoots := make(map[string]string, len(ids))
	memberStates := make(map[string]string, len(ids))
	for _, id := range ids {
		memberRoots[id] = filepath.Join(root, id)
		memberStates[id] = filepath.Join(memberRoots[id], hashicorpStateDirName)
	}
	if err := PrepareHashiCorpAuthorityRootSet(sourceDirectory, target, memberRoots, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, manifest, memberRoots); err != nil {
		t.Fatal(err)
	}
	seedInventoryPath := filepath.Join(root, "seed-inventory.json")
	seedInventory, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID, SourceMembershipPath: sourceMembershipPath, ConversionReceiptPath: receiptPath, ImageDir: imageDirectory, Destinations: memberStates, Quarantine: filepath.Join(root, "quarantine"), Inventory: seedInventoryPath})
	if err != nil {
		t.Fatal(err)
	}
	seedDigest, err := HashiCorpAuthoritySeedInventorySHA256(target, seedInventory)
	if err != nil {
		t.Fatal(err)
	}
	sidecars := make(map[string]HashiCorpFirstStartRestore, len(ids))
	for _, id := range ids {
		sidecar, err := BuildHashiCorpFirstStartRestore(manifest, target, receipt, seedInventory, id, time.Date(2026, 12, 1, 2, 0, 3, 0, time.UTC))
		if err != nil {
			t.Fatal(err)
		}
		sidecars[id] = sidecar
		if err := PublishHashiCorpFirstStartRestore(HashiCorpFirstStartRestorePath(memberRoots[id]), sidecar); err != nil {
			t.Fatal(err)
		}
	}
	bundle, err := BuildHashiCorpFirstStartRestoreBundle(manifest, target, receipt, seedInventory, sidecars, time.Date(2026, 12, 1, 2, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	bundleRaw, err := MarshalHashiCorpFirstStartRestoreBundle(bundle)
	if err != nil {
		t.Fatal(err)
	}
	bundleSum := sha256.Sum256(bundleRaw)
	bundleDigest := hex.EncodeToString(bundleSum[:])
	hold, err := BuildHashiCorpFirstStartActivationHold("dddddddddddddddddddddddddddddddd", manifest, target, bundleDigest, seedDigest, time.Date(2026, 12, 1, 2, 0, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := PublishHashiCorpFirstStartActivationHold(memberRoots[id], hold); err != nil {
			t.Fatal(err)
		}
	}

	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		specs[i] = authorityHCProcessSpec{Directory: memberRoots[id], ClusterID: manifest.Source.ClusterID, NodeID: id, PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, GroupID: target.GroupID, Generation: target.Generation, Bind: addresses[i], Advertise: addresses[i], Members: runtimeMembers, CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"), CAFile: tlsFixture.caFile, Peers: tlsFixture.pins, listener: listeners[i]}
	}
	processes := make(map[string]*authorityHCProcess, len(ids))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	waitAuthorityHCFirstStartHeld(t, processes, manifest.Source.Applied, 40*time.Second)
	// These roots are now owned by live child processes with open bbolt
	// databases. Runtime validation must use static identity, while the
	// offline staging validator must continue to reject them.
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(target, manifest, memberRoots, memberStates); err != nil {
		t.Fatalf("opened first-start runtime roots: %v", err)
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, manifest, memberRoots); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("offline validator accepted live opened roots: %v", err)
	}
	completed, err := InspectHashiCorpTargetState(target, memberStates, time.Date(2026, 12, 1, 2, 0, 6, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	completedPath := filepath.Join(root, "completed-inventory.json")
	if err := PublishHashiCorpTargetStateInventory(completedPath, target, completed); err != nil {
		t.Fatal(err)
	}
	completedDigest, err := HashiCorpTargetStateInventorySHA256(target, completed)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if err := PublishHashiCorpConversionEvidence(memberRoots[id], manifest, target, receiptPath, completedPath); err != nil {
			t.Fatalf("publish conversion evidence %s: %v", id, err)
		}
		if err := PublishHashiCorpFirstStartActivationRelease(memberRoots[id], hold, completedDigest, time.Date(2026, 12, 1, 2, 0, 7, 0, time.UTC)); err != nil {
			t.Fatalf("release first-start hold %s: %v", id, err)
		}
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	post := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 900, Op: "transact", Domain: "namespace", Payload: `{"key":"first-start-post-cut","value":"accepted"}`})
	if post.Error != "" || post.Result == nil || post.Result.Sequence != manifest.Source.Applied+1 {
		t.Fatalf("post-cut append failed: %+v", post)
	}
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+1, 30*time.Second)
	oldLeaderID, oldTerm := leader.spec.NodeID, mustAuthorityHCStatus(t, leader).HashiCorp.Term
	restartID := specs[0].NodeID
	if restartID == oldLeaderID {
		restartID = specs[1].NodeID
	}
	stopFirstStartOwnedProcess(t, processes[restartID])
	delete(processes, restartID)
	processes[restartID] = startAuthorityHCProcess(t, specs[indexOfAuthorityHC(specs, restartID)])
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+1, 40*time.Second)
	stopFirstStartOwnedProcess(t, leader)
	delete(processes, oldLeaderID)
	newLeader := waitAuthorityHCLeader(t, processes, 50*time.Second)
	if status := mustAuthorityHCStatus(t, newLeader); status.HashiCorp.Term <= oldTerm {
		t.Fatalf("leader term=%d did not advance past %d", status.HashiCorp.Term, oldTerm)
	}
	postFailover := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 901, Op: "transact", Domain: "writer-lease", Payload: `{"key":"first-start-failover","value":"accepted"}`})
	if postFailover.Error != "" || postFailover.Result == nil || postFailover.Result.Sequence != manifest.Source.Applied+2 {
		t.Fatalf("post-failover append failed: %+v", postFailover)
	}
	waitAuthorityHCConverged(t, processes, manifest.Source.Applied+2, 30*time.Second)
	verifyFirstStartSameProcessReelection(t, processes, specs, newLeader, manifest.Source.Applied+2)

	// Every owned child must exit before offline inspection of mutable files.
	// This tests intact isolation after real Node.Start/restarts, not public
	// operator policy: the coordinator still refuses serving/accepted writes.
	for _, process := range processes {
		stopFirstStartOwnedProcess(t, process)
	}
	quarantines := make(map[string]string, len(ids))
	before := make(map[string]map[string]firstStartRootPath, len(ids))
	for _, id := range ids {
		quarantines[id] = filepath.Join(root, "opened-root-quarantine", id)
		before[id] = captureFirstStartRootTree(t, memberRoots[id])
	}
	rollbackInventory, err := InspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory, target, manifest,
		memberRoots, quarantines, memberStates, time.Date(2026, 12, 3, 2, 30, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("inspect stopped real runtime roots: %v", err)
	}
	if err := PublishHashiCorpTargetStateInventory(filepath.Join(root, "opened-root-rollback-inventory.json"), target, rollbackInventory); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		if err := RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(sourceDirectory, target, manifest, rollbackInventory,
			memberRoots, quarantines, memberStates); err != nil {
			t.Fatalf("quarantine stopped real runtime roots attempt %d: %v", attempt, err)
		}
		for _, id := range ids {
			if _, err := os.Lstat(memberRoots[id]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("runtime root %q remains after quarantine: %v", id, err)
			}
			if got := captureFirstStartRootTree(t, quarantines[id]); !reflect.DeepEqual(got, before[id]) {
				t.Fatalf("runtime root %q files, modes or SHA-256 changed during whole-root quarantine", id)
			}
		}
	}
}

// Exercise a second activation in the same live process. Restarting that
// process would reread Complete at startup and hide a live re-election bug.
// The slow returning peer changes election scheduling only; all membership,
// identity, quorum, application and native persistence rules stay unchanged.
func verifyFirstStartSameProcessReelection(t *testing.T, processes map[string]*authorityHCProcess, specs []authorityHCProcessSpec, leader *authorityHCProcess, sequence uint64) {
	t.Helper()
	before := mustAuthorityHCStatus(t, leader)
	pid := leader.cmd.Process.Pid
	completePath := HashiCorpFirstStartActivationCompletePath(leader.spec.Directory)
	completeRaw, err := os.ReadFile(completePath)
	if err != nil {
		t.Fatal(err)
	}
	if completed, err := HashiCorpFirstStartActivationCompleted(leader.spec.Directory); err != nil || !completed {
		t.Fatalf("leader has no validated first-start completion: completed=%t err=%v", completed, err)
	}
	complete, err := LoadHashiCorpFirstStartActivationComplete(completePath)
	if err != nil {
		t.Fatal(err)
	}
	completedAt, err := time.Parse(time.RFC3339, complete.ActivatedAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(leader.spec.Directory, complete.ActivatedTerm+1, completedAt); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("publisher allowed replacing Complete with another term: %v", err)
	}
	if err := PublishHashiCorpFirstStartActivationComplete(leader.spec.Directory, complete.ActivatedTerm, completedAt.Add(time.Second)); !errors.Is(err, ErrMigrationFork) {
		t.Fatalf("publisher allowed replacing Complete with another time: %v", err)
	}
	var peer *authorityHCProcess
	for id, process := range processes {
		if id != leader.spec.NodeID {
			peer = process
		}
	}
	if len(processes) != 2 || peer == nil {
		t.Fatal("same-process re-election requires exactly two live members")
	}
	stopFirstStartOwnedProcess(t, peer)
	delete(processes, peer.spec.NodeID)
	deadline := time.Now().Add(10 * time.Second)
	lost := false
	for time.Now().Before(deadline) {
		status := mustAuthorityHCStatus(t, leader)
		if status.HashiCorp.State != "Leader" && !status.Status.Active {
			lost = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !lost {
		t.Fatalf("surviving process never lost actual leadership without quorum: %s", authorityHCDiagnostics(processes))
	}
	check := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 902, Op: "check", Timeout: time.Second})
	if check.Error == "" || (!check.NotLeader && !check.NotReady) {
		t.Fatalf("minority fresh Check did not reject after actual loss of leadership: %+v", check)
	}
	t.Logf("same-process leader lost quorum: node=%s pid=%d previous_term=%d check=%s", leader.spec.NodeID, pid, before.HashiCorp.Term, check.Error)
	// Keep the entire chain canonical and matching, but make its recorded
	// activation term impossible for this live Raft history. A prior-completion
	// reuse path must reject this independently of hold/release binding.
	futureComplete := complete
	futureComplete.ActivatedTerm = before.HashiCorp.Term + 1000
	futureRaw, err := MarshalHashiCorpFirstStartActivationComplete(futureComplete)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(completePath); err != nil {
		t.Fatal(err)
	}
	restoreComplete := true
	defer func() {
		if restoreComplete {
			if err := os.WriteFile(completePath, completeRaw, 0o600); err != nil {
				t.Errorf("restore Complete after negative control: %v", err)
			}
		}
	}()
	peerSpec := specs[indexOfAuthorityHC(specs, peer.spec.NodeID)]
	peerSpec.Heartbeat, peerSpec.Election = 5*time.Second, 5*time.Second
	processes[peer.spec.NodeID] = startAuthorityHCProcess(t, peerSpec)
	deadline = time.Now().Add(15 * time.Second)
	var after authorityHCResponse
	missingRejected := false
	for time.Now().Before(deadline) {
		after = mustAuthorityHCStatus(t, leader)
		if after.HashiCorp.State == "Leader" && after.HashiCorp.Term > before.HashiCorp.Term {
			if after.Status.Active {
				t.Fatalf("same-process activation recreated missing historical Complete: %+v", after)
			}
			if strings.Contains(after.RaftError, "completion disappeared after successful activation") {
				missingRejected = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !missingRejected {
		t.Fatalf("missing historical Complete did not fail at the disappearance guard: %+v", after)
	}
	if _, err := os.Lstat(completePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing historical Complete was republished: %v", err)
	}
	check = mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 905, Op: "check", Timeout: time.Second})
	if check.Error == "" || (!check.NotLeader && !check.NotReady) {
		t.Fatalf("fresh Check accepted missing historical Complete before activation: %+v", check)
	}
	t.Logf("missing historical Complete rejected: node=%s term=%d error=%s", leader.spec.NodeID, after.HashiCorp.Term, after.RaftError)
	if err := os.WriteFile(completePath, futureRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(15 * time.Second)
	futureRejected := false
	for time.Now().Before(deadline) {
		after = mustAuthorityHCStatus(t, leader)
		if after.HashiCorp.State == "Leader" && after.HashiCorp.Term > before.HashiCorp.Term {
			if after.Status.Active {
				t.Fatalf("same-process activation accepted future-term Complete: %+v", after)
			}
			if strings.Contains(after.RaftError, "completion term exceeds current Raft term") {
				futureRejected = true
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !futureRejected {
		t.Fatalf("future-term Complete did not fail at the term guard: %+v", after)
	}
	check = mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 904, Op: "check", Timeout: time.Second})
	if check.Error == "" || (!check.NotLeader && !check.NotReady) {
		t.Fatalf("fresh Check accepted future-term Complete before activation: %+v", check)
	}
	t.Logf("future-term canonical Complete rejected: node=%s term=%d recorded_term=%d error=%s", leader.spec.NodeID, after.HashiCorp.Term, futureComplete.ActivatedTerm, after.RaftError)
	if err := os.WriteFile(completePath, completeRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	restoreComplete = false
	deadline = time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		after = mustAuthorityHCStatus(t, leader)
		if after.HashiCorp.State == "Leader" && after.HashiCorp.Term > before.HashiCorp.Term && after.Status.Active {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if after.HashiCorp.State != "Leader" || after.HashiCorp.Term <= before.HashiCorp.Term || !after.Status.Active {
		t.Fatalf("same process could not reactivate after actual higher-term re-election: node=%s pid=%d previous_term=%d response=%+v diagnostics=%s", leader.spec.NodeID, pid, before.HashiCorp.Term, after, authorityHCDiagnostics(processes))
	}
	if leader.cmd.Process.Pid != pid || processes[leader.spec.NodeID] != leader {
		t.Fatal("leader process was replaced during same-process re-election")
	}
	afterRaw, err := os.ReadFile(completePath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterRaw) != string(completeRaw) {
		t.Fatal("same-process re-election rewrote historical first-start Complete bytes")
	}
	post := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 903, Op: "transact", Domain: "writer-lease", Payload: `{"key":"first-start-same-process-reelection","value":"accepted"}`})
	if post.Error != "" || post.Result == nil || post.Result.Sequence != sequence+1 {
		t.Fatalf("post-re-election append failed: %+v", post)
	}
	waitAuthorityHCConverged(t, processes, sequence+1, 30*time.Second)
	completeSum := sha256.Sum256(completeRaw)
	t.Logf("same-process re-election active: node=%s pid=%d term=%d->%d sequence=%d preserved_complete_sha256=%x", leader.spec.NodeID, pid, before.HashiCorp.Term, after.HashiCorp.Term, sequence+1, completeSum)
}

func stopFirstStartOwnedProcess(t *testing.T, process *authorityHCProcess) {
	t.Helper()
	select {
	case <-process.done:
		t.Errorf("owned member %q exited unexpectedly before SIGKILL: %v\n%s", process.spec.NodeID, process.waitErr, process.stderr.String())
	default:
	}
	process.kill()
	select {
	case <-process.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("owned member %q did not exit before offline inspection", process.spec.NodeID)
	}
	if process.waitErr != nil {
		var exitErr *exec.ExitError
		expectedKill := false
		if errors.As(process.waitErr, &exitErr) {
			status, ok := exitErr.Sys().(syscall.WaitStatus)
			expectedKill = ok && status.Signaled() && status.Signal() == syscall.SIGKILL
		}
		if !expectedKill {
			t.Errorf("owned member %q ended with an unexpected status: %v\n%s", process.spec.NodeID, process.waitErr, process.stderr.String())
		}
	}
	if stderr := process.stderr.String(); strings.Contains(stderr, "WARNING: DATA RACE") {
		t.Errorf("owned member %q reported a data race before SIGKILL:\n%s", process.spec.NodeID, stderr)
	}
}

type firstStartRootPath struct {
	Mode   os.FileMode
	SHA256 string
}

func captureFirstStartRootTree(t *testing.T, root string) map[string]firstStartRootPath {
	t.Helper()
	paths := make(map[string]firstStartRootPath)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		value := firstStartRootPath{Mode: info.Mode()}
		if !info.IsDir() {
			if !info.Mode().IsRegular() {
				t.Fatalf("unexpected non-regular runtime file %s", path)
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(raw)
			value.SHA256 = hex.EncodeToString(sum[:])
		}
		paths[relative] = value
		return nil
	})
	if err != nil {
		t.Fatalf("capture stopped runtime root %s: %v", root, err)
	}
	return paths
}

func waitAuthorityHCFirstStartHeld(t *testing.T, processes map[string]*authorityHCProcess, sequence uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		all := true
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil || response.Status.Last != sequence || response.Status.Applied != sequence || response.HashiCorp.State == "" || response.Status.Active {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("first-start members did not remain held at sequence %d: %s", sequence, authorityHCDiagnostics(processes))
}

func seedProcessMigrationImage(t *testing.T) (AuthorityMigrationManifest, []byte) {
	t.Helper()
	const (
		clusterID = "authority-hashicorp-seed-process"
		nodeID    = "source-weighted-1"
		inc       = "seed-process-generation"
		epoch     = uint64(9)
	)
	commands := []struct {
		domain string
		value  authorityHCValue
	}{
		{domain: "namespace", value: authorityHCValue{Key: "namespace:root", Value: "created"}},
		{domain: "inode-attributes", value: authorityHCValue{Key: "inode:1", Value: "mode=0644,size=0"}},
		{domain: "writer-lease", value: authorityHCValue{Key: "writer:lease-1", Value: "epoch=9,fence=7,ttl=30s"}},
	}
	entries := make([]Entry, 0, len(commands))
	watermarks := make(map[string]uint64, len(commands))
	previous := ""
	for i, command := range commands {
		payload, err := json.Marshal(command.value)
		if err != nil {
			t.Fatal(err)
		}
		entry := Entry{Sequence: uint64(i + 1), Epoch: epoch, Incarnation: inc, Domain: command.domain, Payload: payload, Previous: previous, Decision: "commit"}
		entry.Hash = entryHash(entry)
		entries = append(entries, entry)
		watermarks[command.domain] = entry.Sequence
		previous = entry.Hash
	}
	domains := make([]SnapshotDomain, 0, 3)
	values := map[string]map[string]string{
		"inode-attributes": {"inode:1": "mode=0644,size=0"},
		"namespace":        {"namespace:root": "created"},
		"writer-lease":     {"writer:lease-1": "epoch=9,fence=7,ttl=30s"},
	}
	for _, domain := range []string{"inode-attributes", "namespace", "writer-lease"} {
		payload, err := json.Marshal(authorityHCDomainImage{Applied: watermarks[domain], Values: values[domain]})
		if err != nil {
			t.Fatal(err)
		}
		domains = append(domains, SnapshotDomain{Version: SnapshotDomainVersion, Domain: domain, Applied: watermarks[domain], Payload: payload})
	}
	image := AuthoritySnapshotImage{
		AuthorityVersion: Version, ClusterID: clusterID, SourceNodeID: nodeID,
		SourceIncarnation: inc, SourceEpoch: epoch, Last: uint64(len(entries)), Committed: uint64(len(entries)), Applied: uint64(len(entries)),
		HeadHash: entries[len(entries)-1].Hash, DomainApplied: watermarks, Journal: entries, Domains: domains,
	}
	payload, err := EncodeAuthoritySnapshotImage(image)
	if err != nil {
		t.Fatal(err)
	}
	manifest := migrationManifestForSnapshotImage(t, image)
	return manifest, payload
}

// seedHashiCorpRootSetSource creates the stable weighted source cut required
// by PrepareHashiCorpAuthorityRootSet. The process-seed fixture already owns
// the same journal/image records, so writing those exact records here binds
// root-set publication to a real source database rather than a hand-written
// manifest-only directory.
func seedHashiCorpRootSetSource(t *testing.T, directory string, manifest AuthorityMigrationManifest, image AuthoritySnapshotImage) {
	t.Helper()
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineIdentity(directory, engineIdentityFor(weightedConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(directory, authorityDatabaseFileName), 0o600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists(stateBucket); err != nil {
			return err
		}
		entries := tx.Bucket(entriesBucket)
		if entries == nil {
			var err error
			entries, err = tx.CreateBucket(entriesBucket)
			if err != nil {
				return err
			}
		}
		for _, entry := range image.Journal {
			raw, err := json.Marshal(entry)
			if err != nil {
				return err
			}
			if err := entries.Put(seqKey(entry.Sequence), raw); err != nil {
				return err
			}
		}
		return putState(tx, Status{
			Version: Version, ClusterID: image.ClusterID, NodeID: image.SourceNodeID,
			PeerNodeID: "raft:" + image.ClusterID, Incarnation: image.SourceIncarnation,
			Epoch: image.SourceEpoch, Role: Leader, Last: image.Last, Committed: image.Committed,
			Applied: image.Applied, HeadHash: image.HeadHash, Ready: true,
			DomainApplied: image.DomainApplied, Consensus: consensusStatus(weightedConsensusEngine),
		})
	})
	closeErr := errors.Join(db.Sync(), db.Close())
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if err := publishAuthorityMigration(directory, manifest, nil); err != nil {
		t.Fatal(err)
	}
}
