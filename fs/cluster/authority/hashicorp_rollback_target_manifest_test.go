package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func rollbackTargetFixture(t *testing.T) (HashiCorpTargetManifest, membershipPlanFixture, AuthorityMigrationManifest, string) {
	t.Helper()
	source, _, _ := newMigrationFixture(t)
	authorityManifest, err := PlanAuthorityMigration(source, hashicorpConsensusEngine, time.Date(2026, 12, 9, 6, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "rollback-group", 17,
		authorityManifest.Source.Epoch, targetManifestMembers(), time.Date(2026, 12, 9, 6, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := make([]hashicorpraft.Member, 0, len(target.Members))
	planned := make([]hashicorpraft.MembershipMember, 0, len(target.Members)+1)
	pins := make(map[string]string, len(target.Members)+1)
	for _, member := range target.Members {
		bootstrap = append(bootstrap, hashicorpraft.Member{ID: member.NodeID, Address: member.Address})
		planned = append(planned, hashicorpraft.MembershipMember{ID: member.NodeID, Address: member.Address,
			PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: member.Epoch})
		pins[member.NodeID] = member.CertificateFingerprint
	}
	added := hashicorpraft.MembershipMember{ID: "node-d", Address: "10.0.0.4:17410", PeerNodeID: "raft:d",
		Incarnation: target.Members[0].Incarnation, Epoch: target.Epoch}
	planned = append(planned, added)
	pins[added.ID] = strings.Repeat("d", 64)
	plan, err := hashicorpraft.BuildMembershipPlanWithIdentities(authorityManifest.Source.ClusterID, target.GroupID, 1, nil, bootstrap, planned, pins)
	if err != nil {
		t.Fatal(err)
	}
	return target, membershipPlanFixture{Plan: plan, Bootstrap: bootstrap, Planned: planned, Pins: pins}, authorityManifest, source
}

type membershipPlanFixture struct {
	Plan      hashicorpraft.MembershipPlan
	Bootstrap []hashicorpraft.Member
	Planned   []hashicorpraft.MembershipMember
	Pins      map[string]string
}

func TestHashiCorpRollbackTargetDerivesEffectiveMembersAndBindsImmutableSource(t *testing.T) {
	source, fixture, _, _ := rollbackTargetFixture(t)
	rollback, err := NewHashiCorpRollbackTargetManifest(source, fixture.Plan, time.Date(2026, 12, 9, 6, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatalf("derive rollback target: %v", err)
	}
	if rollback.FormatVersion != hashicorpRollbackTargetManifestVersion || len(rollback.Members) != 4 || len(rollback.StaticMembers) != 3 {
		t.Fatalf("rollback target shape: version=%d members=%d static=%d", rollback.FormatVersion, len(rollback.Members), len(rollback.StaticMembers))
	}
	if rollback.SourceTargetDigest != source.TargetDigest || rollback.TargetDigest == source.TargetDigest {
		t.Fatalf("rollback digest binding: source=%q target=%q want-source=%q", rollback.SourceTargetDigest, rollback.TargetDigest, source.TargetDigest)
	}
	if rollback.MembershipPlanRevision != fixture.Plan.Revision || rollback.MembershipPlanDigest != fixture.Plan.Digest {
		t.Fatalf("rollback plan binding: revision=%d digest=%q", rollback.MembershipPlanRevision, rollback.MembershipPlanDigest)
	}
	for index, member := range rollback.StaticMembers {
		if member != source.Members[index] {
			t.Fatalf("static member %d changed: %+v != %+v", index, member, source.Members[index])
		}
	}
	if !HashiCorpTargetMatchesDurableIdentity(rollback, source.MigrationID, source.TargetDigest) {
		t.Fatal("derived rollback target does not match the immutable durable target digest")
	}
	if HashiCorpTargetMatchesDurableIdentity(rollback, source.MigrationID, strings.Repeat("0", 64)) {
		t.Fatal("derived rollback target matched an unrelated durable target digest")
	}
	if err := ValidateHashiCorpRollbackTargetManifest(rollback, source, fixture.Plan); err != nil {
		t.Fatalf("validate derived rollback target: %v", err)
	}
	path := filepath.Join(t.TempDir(), "rollback-target.json")
	if err := PublishHashiCorpTargetManifest(path, rollback); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetManifest(path)
	if err != nil || loaded.TargetDigest != rollback.TargetDigest || len(loaded.Members) != 4 {
		t.Fatalf("published rollback target round trip: %+v err=%v", loaded, err)
	}
}

func TestHashiCorpRollbackTargetRejectsPlanIdentityPinAndMemberDrift(t *testing.T) {
	source, fixture, authorityManifest, _ := rollbackTargetFixture(t)
	if _, err := NewHashiCorpRollbackTargetManifest(source, fixture.Plan, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	newPlan := func(mutate func(*[]hashicorpraft.MembershipMember, map[string]string)) hashicorpraft.MembershipPlan {
		members := append([]hashicorpraft.MembershipMember(nil), fixture.Planned...)
		pins := make(map[string]string, len(fixture.Pins))
		for id, pin := range fixture.Pins {
			pins[id] = pin
		}
		mutate(&members, pins)
		plan, err := hashicorpraft.BuildMembershipPlanWithIdentities(authorityManifest.Source.ClusterID, source.GroupID, 1, nil, fixture.Bootstrap, members, pins)
		if err != nil {
			t.Fatal(err)
		}
		return plan
	}
	staticAddressDrift := newPlan(func(members *[]hashicorpraft.MembershipMember, _ map[string]string) {
		(*members)[0].Address = "10.0.0.99:17410"
	})
	if _, err := NewHashiCorpRollbackTargetManifest(source, staticAddressDrift, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("static address drift accepted: %v", err)
	}
	addedIdentityDrift := newPlan(func(members *[]hashicorpraft.MembershipMember, _ map[string]string) {
		(*members)[3].Incarnation = "other-incarnation"
	})
	driftedTarget, err := NewHashiCorpRollbackTargetManifest(source, addedIdentityDrift, time.Now().UTC())
	if err != nil {
		t.Fatalf("derive from a self-consistent drifted plan: %v", err)
	}
	if driftedTarget.MembershipPlanDigest != addedIdentityDrift.Digest || driftedTarget.MembershipPlanDigest == fixture.Plan.Digest {
		t.Fatal("plan-added identity drift was not bound to the actual plan digest")
	}
	if err := ValidateHashiCorpRollbackTargetManifest(driftedTarget, source, fixture.Plan); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("plan-added incarnation drift validated against the originating plan: %v", err)
	}
	pinDrift := newPlan(func(_ *[]hashicorpraft.MembershipMember, pins map[string]string) {
		pins["node-a"] = strings.Repeat("9", 64)
	})
	if _, err := NewHashiCorpRollbackTargetManifest(source, pinDrift, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("static certificate pin drift accepted: %v", err)
	}
	missingPin := fixture.Plan
	missingPin.PeerCertificates = make(map[string]string, len(fixture.Plan.PeerCertificates))
	for id, pin := range fixture.Plan.PeerCertificates {
		missingPin.PeerCertificates[id] = pin
	}
	delete(missingPin.PeerCertificates, "node-d")
	if _, err := NewHashiCorpRollbackTargetManifest(source, missingPin, time.Now().UTC()); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("plan-added member without pin accepted: %v", err)
	}
}

func TestHashiCorpRollbackTargetSupportsPlanRemovalWithoutRewritingStaticTarget(t *testing.T) {
	source, fixture, authorityManifest, _ := rollbackTargetFixture(t)
	first, err := NewHashiCorpRollbackTargetManifest(source, fixture.Plan, time.Date(2026, 12, 9, 6, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	remaining := make([]hashicorpraft.MembershipMember, 0, len(fixture.Planned))
	for _, member := range fixture.Planned {
		if member.ID == "node-b" {
			continue
		}
		remaining = append(remaining, member)
	}
	pins := make(map[string]string, len(remaining))
	for _, member := range remaining {
		pins[member.ID] = fixture.Pins[member.ID]
	}
	second, err := hashicorpraft.BuildMembershipPlanWithIdentities(authorityManifest.Source.ClusterID, source.GroupID, 2, &fixture.Plan, fixture.Bootstrap, remaining, pins)
	if err != nil {
		t.Fatal(err)
	}
	rollback, err := NewHashiCorpRollbackTargetManifest(source, second, time.Date(2026, 12, 9, 6, 0, 3, 0, time.UTC))
	if err != nil {
		t.Fatalf("derive rollback target after plan removal: %v", err)
	}
	if len(rollback.Members) != 3 || len(rollback.StaticMembers) != 3 {
		t.Fatalf("removed plan member remained effective: members=%d static=%d", len(rollback.Members), len(rollback.StaticMembers))
	}
	for _, member := range rollback.Members {
		if member.NodeID == "node-b" {
			t.Fatal("removed node-b remained in the effective rollback member set")
		}
	}
	if rollback.SourceTargetDigest != source.TargetDigest || first.SourceTargetDigest != rollback.SourceTargetDigest {
		t.Fatal("plan removal changed the immutable source target digest")
	}
	if err := ValidateHashiCorpRollbackTargetManifest(rollback, source, second); err != nil {
		t.Fatalf("validate plan-removal rollback target: %v", err)
	}
}

func writeInventoryStateMemberWithoutBootstrap(t *testing.T, directory string, target HashiCorpTargetManifest, member HashiCorpTargetMember) {
	t.Helper()
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	static := HashiCorpTargetStaticMembers(target)
	staticMembers := make([]hashicorpraft.Member, 0, len(static))
	for _, targetMember := range static {
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: targetMember.NodeID, Address: targetMember.Address})
	}
	if _, err := hashicorpraft.EnsureIdentity(directory, hashicorpraft.IdentitySpec{
		ClusterID: target.ClusterID, NodeID: member.NodeID, PeerNodeID: member.PeerNodeID,
		Incarnation: member.Incarnation, Epoch: target.Epoch, GroupID: target.GroupID,
		Generation: target.Generation, Members: staticMembers,
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(directory, "snapshots", "snapshots"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "raft.db"), []byte("durable-raft-store"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestHashiCorpRollbackTargetInventoryBindsPlanAddedBootstrapAbsence(t *testing.T) {
	source, fixture, _, _ := rollbackTargetFixture(t)
	rollback, err := NewHashiCorpRollbackTargetManifest(source, fixture.Plan, time.Date(2026, 12, 9, 6, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	directories := make(map[string]string, len(rollback.Members))
	for _, member := range rollback.Members {
		directory := filepath.Join(root, member.NodeID)
		if hashiCorpTargetMemberIsStatic(rollback, member.NodeID) {
			writeInventoryStateMember(t, directory, rollback, member)
		} else {
			writeInventoryStateMemberWithoutBootstrap(t, directory, rollback, member)
		}
		directories[member.NodeID] = directory
	}
	inventory, err := InspectHashiCorpTargetState(rollback, directories, time.Date(2026, 12, 9, 6, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatalf("inspect four-member rollback inventory: %v", err)
	}
	if len(inventory.Members) != 4 || inventory.TargetDigest != rollback.TargetDigest {
		t.Fatalf("rollback inventory shape: %+v", inventory)
	}
	absent := sha256.Sum256([]byte("absent"))
	wantAbsent := hex.EncodeToString(absent[:])
	for _, record := range inventory.Members {
		if record.NodeID == "node-d" {
			if record.BootstrapState != "absent" || record.BootstrapSHA256 != wantAbsent {
				t.Fatalf("plan-added bootstrap state: %+v", record)
			}
		} else if record.BootstrapState != "complete" {
			t.Fatalf("static bootstrap state for %s: %+v", record.NodeID, record)
		}
	}
	if err := ValidateHashiCorpTargetStateInventory(rollback, inventory); err != nil {
		t.Fatalf("validate rollback inventory: %v", err)
	}
	path := filepath.Join(t.TempDir(), "rollback-inventory.json")
	if err := PublishHashiCorpTargetStateInventory(path, rollback, inventory); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetStateInventory(path, rollback)
	if err != nil || len(loaded.Members) != 4 {
		t.Fatalf("rollback inventory round trip: %+v err=%v", loaded, err)
	}
	tampered := inventory
	tampered.Members = append([]HashiCorpTargetStateRecord(nil), inventory.Members...)
	for index := range tampered.Members {
		if tampered.Members[index].NodeID == "node-d" {
			tampered.Members[index].BootstrapState = "complete"
		}
	}
	if err := ValidateHashiCorpTargetStateInventory(rollback, tampered); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("plan-added completed bootstrap marker accepted: %v", err)
	}
	staticTampered := inventory
	staticTampered.Members = append([]HashiCorpTargetStateRecord(nil), inventory.Members...)
	for index := range staticTampered.Members {
		if staticTampered.Members[index].NodeID != "node-d" {
			staticTampered.Members[index].BootstrapState = "absent"
			break
		}
	}
	if err := ValidateHashiCorpTargetStateInventory(rollback, staticTampered); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("static absent bootstrap marker accepted: %v", err)
	}
}

func TestHashiCorpRollbackRuntimeRootsAcceptOnlyPlanAddedEmptyRoot(t *testing.T) {
	source, fixture, authorityManifest, sourceDirectory := rollbackTargetFixture(t)
	rollback, err := NewHashiCorpRollbackTargetManifest(source, fixture.Plan, time.Date(2026, 12, 9, 6, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	staticDestinations := make(map[string]string, len(source.Members))
	destinations := make(map[string]string, len(rollback.Members))
	states := make(map[string]string, len(rollback.Members))
	for _, member := range source.Members {
		staticDestinations[member.NodeID] = filepath.Join(root, "opened", member.NodeID)
	}
	if err := PrepareHashiCorpAuthorityRootSet(sourceDirectory, source, staticDestinations, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	for _, member := range rollback.Members {
		destination := filepath.Join(root, "opened", member.NodeID)
		destinations[member.NodeID] = destination
		states[member.NodeID] = filepath.Join(destination, hashicorpStateDirName)
		if hashiCorpTargetMemberIsStatic(rollback, member.NodeID) {
			if err := writeEngineIdentity(destination, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(destination, authorityDatabaseFileName), []byte("opened-authority-db"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(states[member.NodeID], 0700); err != nil {
				t.Fatal(err)
			}
			writeInventoryStateMember(t, states[member.NodeID], rollback, member)
			continue
		}
		if err := os.MkdirAll(destination, 0700); err != nil {
			t.Fatal(err)
		}
		if err := writeEngineIdentity(destination, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(destination, authorityDatabaseFileName), []byte("opened-authority-db"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(states[member.NodeID], 0700); err != nil {
			t.Fatal(err)
		}
		writeInventoryStateMemberWithoutBootstrap(t, states[member.NodeID], rollback, member)
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(rollback, authorityManifest, destinations, states); err != nil {
		t.Fatalf("plan-added empty root rejected: %v", err)
	}
	addedRoot := destinations["node-d"]
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(addedRoot), source); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(rollback, authorityManifest, destinations, states); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("plan-added root with target manifest accepted: %v", err)
	}
	if err := os.Remove(HashiCorpTargetManifestPath(addedRoot)); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(addedRoot, "bootstrap-state.json"), []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRuntimeRootSet(rollback, authorityManifest, destinations, states); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("plan-added root with bootstrap marker accepted: %v", err)
	}
}

func TestHashiCorpRollbackQuarantineUsesEffectivePlanMembers(t *testing.T) {
	source, fixture, authorityManifest, sourceDirectory := rollbackTargetFixture(t)
	remaining := make([]hashicorpraft.MembershipMember, 0, len(fixture.Planned))
	for _, member := range fixture.Planned {
		if member.ID == "node-b" {
			continue
		}
		remaining = append(remaining, member)
	}
	pins := make(map[string]string, len(remaining))
	for _, member := range remaining {
		pins[member.ID] = fixture.Pins[member.ID]
	}
	second, err := hashicorpraft.BuildMembershipPlanWithIdentities(authorityManifest.Source.ClusterID, source.GroupID, 2, &fixture.Plan, fixture.Bootstrap, remaining, pins)
	if err != nil {
		t.Fatal(err)
	}
	rollback, err := NewHashiCorpRollbackTargetManifest(source, second, time.Date(2026, 12, 9, 6, 0, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	staticDestinations := make(map[string]string, len(source.Members))
	destinations := make(map[string]string, len(source.Members))
	quarantines := make(map[string]string, len(source.Members))
	states := make(map[string]string, len(source.Members))
	for _, member := range source.Members {
		staticDestinations[member.NodeID] = filepath.Join(root, "opened", member.NodeID)
		destinations[member.NodeID] = filepath.Join(root, "opened", member.NodeID)
		quarantines[member.NodeID] = filepath.Join(root, "quarantine", member.NodeID)
		states[member.NodeID] = filepath.Join(root, "opened", member.NodeID, hashicorpStateDirName)
	}
	addedRoot := filepath.Join(root, "opened", "node-d")
	destinations["node-d"] = addedRoot
	quarantines["node-d"] = filepath.Join(root, "quarantine", "node-d")
	states["node-d"] = filepath.Join(addedRoot, hashicorpStateDirName)
	if err := PrepareHashiCorpAuthorityRootSet(sourceDirectory, source, staticDestinations, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	for _, member := range source.Members {
		destination := destinations[member.NodeID]
		if err := writeEngineIdentity(destination, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(destination, authorityDatabaseFileName), []byte("opened-authority-db"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(states[member.NodeID], 0700); err != nil {
			t.Fatal(err)
		}
		writeInventoryStateMember(t, states[member.NodeID], rollback, member)
	}
	if err := os.MkdirAll(addedRoot, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeEngineIdentity(addedRoot, engineIdentityFor(hashicorpConsensusEngine), nil); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(addedRoot, authorityDatabaseFileName), []byte("opened-authority-db"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(states["node-d"], 0700); err != nil {
		t.Fatal(err)
	}
	for _, member := range rollback.Members {
		if member.NodeID == "node-d" {
			writeInventoryStateMemberWithoutBootstrap(t, states["node-d"], rollback, member)
		}
	}
	selected := map[string]string{}
	selectedStates := map[string]string{}
	selectedQuarantines := map[string]string{}
	for _, member := range rollback.Members {
		selected[member.NodeID] = destinations[member.NodeID]
		selectedStates[member.NodeID] = states[member.NodeID]
		selectedQuarantines[member.NodeID] = quarantines[member.NodeID]
	}
	inventory, err := InspectHashiCorpAuthorityRuntimeRootSetForRollback(sourceDirectory, rollback, authorityManifest, selected, selectedQuarantines, selectedStates, time.Date(2026, 12, 9, 6, 0, 4, 0, time.UTC))
	if err != nil {
		t.Fatalf("inspect plan-removal roots: %v", err)
	}
	if len(inventory.Members) != 3 {
		t.Fatalf("plan-removal inventory members=%d", len(inventory.Members))
	}
	for _, record := range inventory.Members {
		if record.NodeID == "node-b" {
			t.Fatal("removed member node-b remained in inventory")
		}
	}
	if err := RollbackHashiCorpAuthorityRuntimeRootSetToQuarantines(sourceDirectory, rollback, authorityManifest, inventory, selected, selectedQuarantines, selectedStates); err != nil {
		t.Fatalf("quarantine effective plan members: %v", err)
	}
	for _, member := range rollback.Members {
		if _, err := os.Lstat(selected[member.NodeID]); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("effective member %s root not moved: %v", member.NodeID, err)
		}
		if _, err := os.Lstat(quarantines[member.NodeID]); err != nil {
			t.Fatalf("effective member %s quarantine missing: %v", member.NodeID, err)
		}
	}
	if _, err := os.Lstat(destinations["node-b"]); err != nil {
		t.Fatalf("removed plan member root was moved: %v", err)
	}
}

func firstPlanFromFixture(t *testing.T, fixture membershipPlanFixture) hashicorpraft.MembershipPlan {
	t.Helper()
	return fixture.Plan
}
