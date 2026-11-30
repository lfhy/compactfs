//go:build linux

package authority

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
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
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		directory := filepath.Join(root, id)
		memberDirectories[id] = filepath.Join(directory, hashicorpStateDirName)
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: manifest.Source.ClusterID, NodeID: id,
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			GroupID: target.GroupID, Generation: target.Generation,
			Bind: addresses[i], Advertise: addresses[i], Members: runtimeMembers,
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins, listener: listeners[i],
		}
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
		if err := os.WriteFile(filepath.Join(spec.Directory, authorityMigrationFile), mustJSON(t, manifest), 0o600); err != nil {
			t.Fatal(err)
		}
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
