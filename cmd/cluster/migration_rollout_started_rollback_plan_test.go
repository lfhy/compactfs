package clusterruntime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

type startedRollbackPlanFixture struct {
	Source  cm.HashiCorpTargetManifest
	Plan    hashicorpraft.MembershipPlan
	Members []cm.HashiCorpTargetMember
}

func newStartedRollbackPlanFixture(t *testing.T, planMemberIDs []string) startedRollbackPlanFixture {
	t.Helper()
	sourceDir := filepath.Join(t.TempDir(), "source")
	authority, err := cm.Open(cm.Config{Directory: sourceDir, ClusterID: "cluster-startedrb4", NodeID: "source-meta",
		PeerNodeID: "peer-source", Incarnation: "inc-source", Epoch: 7, Role: cm.Leader, Weighted: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Close(); err != nil {
		t.Fatal(err)
	}
	manifest, err := cm.PlanAuthorityMigrationTo(sourceDir, cm.EngineHashiCorpRaft, time.Date(2026, 12, 9, 7, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	members := make([]cm.HashiCorpTargetMember, 0, 3)
	for index, id := range []string{"meta-1", "meta-2", "meta-3"} {
		members = append(members, cm.HashiCorpTargetMember{NodeID: id, Address: "127.0.0.1:19" + string(rune('1'+index)) + "01",
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			CertificateFingerprint: strings.Repeat(string(rune('a'+index)), 64)})
	}
	target, err := cm.NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "rollback-group", 4,
		manifest.Source.Epoch, members, time.Date(2026, 12, 9, 7, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	bootstrap := make([]hashicorpraft.Member, 0, 3)
	identity := make(map[string]cm.HashiCorpTargetMember, 3)
	for _, member := range target.Members {
		bootstrap = append(bootstrap, hashicorpraft.Member{ID: member.NodeID, Address: member.Address})
		identity[member.NodeID] = member
	}
	planned := make([]hashicorpraft.MembershipMember, 0, len(planMemberIDs))
	pins := make(map[string]string, len(planMemberIDs))
	for index, id := range planMemberIDs {
		member, ok := identity[id]
		if !ok {
			member = cm.HashiCorpTargetMember{NodeID: id, Address: "127.0.0.1:2900" + string(rune('1'+index)),
				PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
				CertificateFingerprint: strings.Repeat("d", 64)}
		}
		planned = append(planned, hashicorpraft.MembershipMember{ID: member.NodeID, Address: member.Address,
			PeerNodeID: member.PeerNodeID, Incarnation: member.Incarnation, Epoch: member.Epoch})
		pins[member.NodeID] = member.CertificateFingerprint
	}
	plan, err := hashicorpraft.BuildMembershipPlanWithIdentities(manifest.Source.ClusterID, target.GroupID, 1, nil, bootstrap, planned, pins)
	if err != nil {
		t.Fatal(err)
	}
	return startedRollbackPlanFixture{Source: target, Plan: plan, Members: members}
}

func startedRollbackPlanDirectories(root string, ids []string) (map[string]string, map[string]string, map[string]string) {
	destinations := make(map[string]string, len(ids))
	quarantines := make(map[string]string, len(ids))
	states := make(map[string]string, len(ids))
	for _, id := range ids {
		destinations[id] = filepath.Join(root, "members", id, "authority")
		quarantines[id] = filepath.Join(root, "quarantine", id)
		states[id] = filepath.Join(destinations[id], cm.HashiCorpStateDirectoryName)
	}
	return destinations, quarantines, states
}

func TestHashiCorpStartedRollbackPlanBindsEffectiveTargetAndDirectories(t *testing.T) {
	fixture := newStartedRollbackPlanFixture(t, []string{"meta-1", "meta-2", "meta-3", "meta-4"})
	destinations, quarantines, states := startedRollbackPlanDirectories(t.TempDir(), []string{"meta-1", "meta-2", "meta-3", "meta-4"})
	value, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, fixture.Plan, destinations, quarantines, states,
		time.Date(2026, 12, 9, 7, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatalf("build plan: %v", err)
	}
	if value.FormatVersion != hashicorpStartedRollbackPlanVersion || value.SourceTargetDigest != fixture.Source.TargetDigest {
		t.Fatalf("plan identity: %+v", value)
	}
	if got := value.MemberIDs(); strings.Join(got, ",") != "meta-1,meta-2,meta-3,meta-4" {
		t.Fatalf("plan member set: %v", got)
	}
	if len(value.Target.StaticMembers) != 3 || len(value.Target.Members) != 4 || value.Target.SourceTargetDigest != fixture.Source.TargetDigest {
		t.Fatalf("plan effective target: %+v", value.Target)
	}
	path := filepath.Join(t.TempDir(), "started-rollback-plan.json")
	if err := PublishHashiCorpStartedRollbackPlan(path, value); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpStartedRollbackPlan(path, fixture.Source, fixture.Plan)
	if err != nil {
		t.Fatalf("load plan: %v", err)
	}
	digest, err := HashiCorpStartedRollbackPlanSHA256(loaded)
	if err != nil || len(digest) != 64 {
		t.Fatalf("plan digest=%q err=%v", digest, err)
	}
	if err := PublishHashiCorpStartedRollbackPlan(path, loaded); err != nil {
		t.Fatalf("exact republish: %v", err)
	}
}

func TestHashiCorpStartedRollbackPlanRejectsDirectoryDrift(t *testing.T) {
	fixture := newStartedRollbackPlanFixture(t, []string{"meta-1", "meta-2", "meta-3", "meta-4"})
	destinations, quarantines, states := startedRollbackPlanDirectories(t.TempDir(), []string{"meta-1", "meta-2", "meta-3", "meta-4"})
	value, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, fixture.Plan, destinations, quarantines, states,
		time.Date(2026, 12, 9, 7, 1, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(){
		"missing destination": func() { delete(destinations, "meta-4") },
		"extra destination":   func() { destinations["meta-5"] = filepath.Join(t.TempDir(), "five") },
		"aliased destination": func() { destinations["meta-4"] = destinations["meta-1"] },
		"overlapping quarantine": func() {
			quarantines["meta-4"] = filepath.Join(destinations["meta-1"], "inside")
		},
		"state outside root": func() {
			states["meta-4"] = filepath.Join(t.TempDir(), cm.HashiCorpStateDirectoryName)
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := value
			candidate.DestinationDirectories = cloneStringMap(value.DestinationDirectories)
			candidate.QuarantineDirectories = cloneStringMap(value.QuarantineDirectories)
			candidate.StateDirectories = cloneStringMap(value.StateDirectories)
			mutate()
			candidate.DestinationDirectories = cloneStringMap(destinations)
			candidate.QuarantineDirectories = cloneStringMap(quarantines)
			candidate.StateDirectories = cloneStringMap(states)
			if err := ValidateHashiCorpStartedRollbackPlan(candidate, fixture.Source, fixture.Plan); err == nil {
				t.Fatal("drifted plan was accepted")
			}
		})
	}
}

func TestHashiCorpStartedRollbackPlanRejectsPlanAndTargetDrift(t *testing.T) {
	fixture := newStartedRollbackPlanFixture(t, []string{"meta-1", "meta-2", "meta-3", "meta-4"})
	ids := []string{"meta-1", "meta-2", "meta-3", "meta-4"}
	destinations, quarantines, states := startedRollbackPlanDirectories(t.TempDir(), ids)
	value, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, fixture.Plan, destinations, quarantines, states,
		time.Date(2026, 12, 9, 7, 2, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	// A successor plan that removes an original voter changes the effective
	// set; the recorded plan must not silently validate against it.
	removed := []hashicorpraft.Member{}
	for _, member := range fixture.Plan.Members {
		if member.ID != "meta-3" {
			removed = append(removed, hashicorpraft.Member{ID: member.ID, Address: member.Address})
		}
	}
	successor, err := hashicorpraft.BuildMembershipPlanWithIdentities(fixture.Source.ClusterID, fixture.Source.GroupID, 2,
		&fixture.Plan, removed, []hashicorpraft.MembershipMember{
			{ID: "meta-1", Address: fixture.Plan.Members[0].Address, PeerNodeID: "raft:meta-1", Incarnation: fixture.Plan.Members[0].Incarnation, Epoch: fixture.Plan.Members[0].Epoch},
			{ID: "meta-2", Address: fixture.Plan.Members[1].Address, PeerNodeID: "raft:meta-2", Incarnation: fixture.Plan.Members[1].Incarnation, Epoch: fixture.Plan.Members[1].Epoch},
			{ID: "meta-4", Address: fixture.Plan.Members[3].Address, PeerNodeID: "raft:meta-4", Incarnation: fixture.Plan.Members[3].Incarnation, Epoch: fixture.Plan.Members[3].Epoch},
		}, map[string]string{"meta-1": strings.Repeat("a", 64), "meta-2": strings.Repeat("b", 64), "meta-4": strings.Repeat("d", 64)})
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpStartedRollbackPlan(value, fixture.Source, successor); err == nil {
		t.Fatal("plan derived from a different membership revision was accepted")
	}
	drifted := fixture.Source
	drifted.TargetDigest = strings.Repeat("0", 64)
	if err := ValidateHashiCorpStartedRollbackPlan(value, drifted, fixture.Plan); err == nil {
		t.Fatal("plan with a different immutable source target was accepted")
	}
	tampered := value
	tampered.Target = value.Target
	tampered.Target.Members = append([]cm.HashiCorpTargetMember(nil), value.Target.Members...)
	tampered.Target.Members[3].PeerNodeID = "raft:forged"
	if err := ValidateHashiCorpStartedRollbackPlan(tampered, fixture.Source, fixture.Plan); err == nil {
		t.Fatal("plan with forged effective member identity was accepted")
	}
}

func TestHashiCorpStartedRollbackPlanProjectsMoreThanFourMembers(t *testing.T) {
	// The effective rollback set is the live plan, not the immutable
	// three-member target. A plan that grew to six voters (three target
	// members plus three plan additions) and later shrank back to four must
	// derive an exact six-member and then an exact four-member artifact, while
	// the static provenance and source digest stay unchanged.
	all := []string{"meta-1", "meta-2", "meta-3", "meta-4", "meta-5", "meta-6"}
	fixture := newStartedRollbackPlanFixture(t, all)
	destinations, quarantines, states := startedRollbackPlanDirectories(t.TempDir(), all)
	value, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, fixture.Plan, destinations, quarantines, states,
		time.Date(2026, 12, 9, 7, 4, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("build six-member plan: %v", err)
	}
	if got := strings.Join(value.MemberIDs(), ","); got != strings.Join(all, ",") {
		t.Fatalf("six-member plan set: %s", got)
	}
	if len(value.Target.Members) != 6 || len(value.Target.StaticMembers) != 3 || value.Target.SourceTargetDigest != fixture.Source.TargetDigest {
		t.Fatalf("six-member effective target: %+v", value.Target)
	}
	for _, member := range value.Target.Members {
		if member.CertificateFingerprint != fixture.Plan.PeerCertificates[member.NodeID] {
			t.Fatalf("member %s lost its plan pin: %+v", member.NodeID, member)
		}
	}
	if err := ValidateHashiCorpStartedRollbackPlan(value, fixture.Source, fixture.Plan); err != nil {
		t.Fatalf("six-member plan validation: %v", err)
	}

	// A successor revision removes two voters. The recorded six-member plan
	// must not validate against it, and a fresh derivation must contain only
	// the four survivors.
	survivors := []string{"meta-1", "meta-3", "meta-4", "meta-6"}
	removed := []hashicorpraft.Member{}
	identities := []hashicorpraft.MembershipMember{}
	for _, member := range fixture.Plan.Members {
		if member.ID == "meta-2" || member.ID == "meta-5" {
			removed = append(removed, hashicorpraft.Member{ID: member.ID, Address: member.Address})
			continue
		}
		identities = append(identities, member)
	}
	successorPins := make(map[string]string, len(survivors))
	for _, id := range survivors {
		successorPins[id] = fixture.Plan.PeerCertificates[id]
	}
	successor, err := hashicorpraft.BuildMembershipPlanWithIdentities(fixture.Source.ClusterID, fixture.Source.GroupID, 2,
		&fixture.Plan, removed, identities, successorPins)
	if err != nil {
		t.Fatalf("build successor plan: %v", err)
	}
	if err := ValidateHashiCorpStartedRollbackPlan(value, fixture.Source, successor); err == nil {
		t.Fatal("six-member plan was accepted against a four-member successor plan")
	}
	successorDestinations, successorQuarantines, successorStates := startedRollbackPlanDirectories(t.TempDir(), survivors)
	successorValue, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, successor, successorDestinations, successorQuarantines, successorStates,
		time.Date(2026, 12, 9, 7, 5, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("build four-member successor plan: %v", err)
	}
	if got := strings.Join(successorValue.MemberIDs(), ","); got != strings.Join(survivors, ",") {
		t.Fatalf("successor plan set: %s", got)
	}
	if successorValue.Target.MembershipPlanRevision != 2 || len(successorValue.Target.Members) != 4 {
		t.Fatalf("successor effective target: %+v", successorValue.Target)
	}
	if err := ValidateHashiCorpStartedRollbackPlan(successorValue, fixture.Source, successor); err != nil {
		t.Fatalf("successor plan validation: %v", err)
	}
}

func TestHashiCorpStartedRollbackPlanSupportsPlanRemoval(t *testing.T) {
	// A RemoveServer/plan deletion must remain rollback-able: the derived
	// effective set is two voters while the immutable static provenance stays
	// at three and the source digest is unchanged.
	fixture := newStartedRollbackPlanFixture(t, []string{"meta-1", "meta-3"})
	destinations, quarantines, states := startedRollbackPlanDirectories(t.TempDir(), []string{"meta-1", "meta-3"})
	value, err := BuildHashiCorpStartedRollbackPlan(fixture.Source, fixture.Plan, destinations, quarantines, states,
		time.Date(2026, 12, 9, 7, 3, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if len(value.Target.Members) != 2 || len(value.Target.StaticMembers) != 3 || value.Target.SourceTargetDigest != fixture.Source.TargetDigest {
		t.Fatalf("plan-removal target: %+v", value.Target)
	}
	if got := value.MemberIDs(); strings.Join(got, ",") != "meta-1,meta-3" {
		t.Fatalf("plan-removal members: %v", got)
	}
	if err := ValidateHashiCorpStartedRollbackPlan(value, fixture.Source, fixture.Plan); err != nil {
		t.Fatalf("plan-removal validation: %v", err)
	}
	if _, err := os.Stat(filepath.Join(value.DestinationDirectories["meta-2"], "hashicorp")); err == nil {
		t.Fatal("removed member unexpectedly has a prepared state directory")
	}
}
