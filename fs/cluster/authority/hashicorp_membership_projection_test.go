package authority

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestHashiCorpSnapshotPeersFollowEffectiveMembershipPlan covers the migrated
// target restart shape: hashicorp-target.json keeps the original three-member
// set, while an online plan adds a fourth voter with an explicit identity. The
// snapshot producer projection must cover all four planned voters, not the
// immutable target manifest, and must fail closed when the added voter has no
// identity binding.
func TestHashiCorpSnapshotPeersFollowEffectiveMembershipPlan(t *testing.T) {
	fixture := newConversionReceiptFixture(t)
	directory := t.TempDir()
	if err := publishAuthorityMigration(directory, fixture.authority, nil); err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(directory), fixture.target); err != nil {
		t.Fatal(err)
	}
	bootstrap := make([]hashicorpraft.Member, len(fixture.target.Members))
	planned := make([]hashicorpraft.MembershipMember, len(fixture.target.Members))
	pins := make(map[string]string, len(fixture.target.Members)+1)
	for i, member := range fixture.target.Members {
		bootstrap[i] = hashicorpraft.Member{ID: member.NodeID, Address: member.Address}
		planned[i] = hashicorpraft.MembershipMember{
			ID: member.NodeID, Address: member.Address, PeerNodeID: member.PeerNodeID,
			Incarnation: member.Incarnation, Epoch: member.Epoch,
		}
		pins[member.NodeID] = member.CertificateFingerprint
	}
	added := hashicorpraft.MembershipMember{
		ID: "added-meta", Address: "127.0.0.1:17999", PeerNodeID: "raft:added-meta",
		Incarnation: fixture.target.Members[0].Incarnation, Epoch: fixture.target.Epoch,
	}
	planned = append(planned, added)
	pins[added.ID] = fixture.target.Members[0].CertificateFingerprint
	plan, err := hashicorpraft.BuildMembershipPlanWithIdentities(fixture.authority.Source.ClusterID, fixture.target.GroupID, 1, nil, bootstrap, planned, pins)
	if err != nil {
		t.Fatal(err)
	}
	local := fixture.target.Members[0]
	cfg := Config{
		Directory: directory, ClusterID: fixture.authority.Source.ClusterID, NodeID: local.NodeID,
		PeerNodeID: local.PeerNodeID, Incarnation: local.Incarnation, Epoch: local.Epoch,
		Engine: EngineHashiCorpRaft,
		Hashicorp: &HashicorpConfig{
			GroupID: fixture.target.GroupID, Generation: fixture.target.Generation,
			Advertise: local.Address, Membership: &plan,
			Transport: &hashicorpraft.SecureTransport{PeerCertificates: pins},
		},
	}
	a := &Authority{cfg: cfg}
	peers, err := a.hashicorpSnapshotPeersIfPresent()
	if err != nil {
		t.Fatalf("effective membership projection: %v", err)
	}
	if len(peers) != 4 || peers[added.ID] != added.PeerNodeID || peers[local.NodeID] != local.PeerNodeID {
		t.Fatalf("snapshot peers=%v, want all four planned voters", peers)
	}

	legacyMembers := make([]hashicorpraft.MembershipMember, len(planned))
	for i, member := range planned {
		legacyMembers[i] = hashicorpraft.MembershipMember{ID: member.ID, Address: member.Address}
	}
	legacyPlan, err := hashicorpraft.BuildMembershipPlanWithIdentities(fixture.authority.Source.ClusterID, fixture.target.GroupID, 1, nil, bootstrap, legacyMembers, pins)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Hashicorp.Membership = &legacyPlan
	if _, err := (&Authority{cfg: cfg}).hashicorpSnapshotPeersIfPresent(); err == nil {
		t.Fatal("plan-added voter without identity was projected into snapshot provenance")
	}

	// The target manifest itself remains immutable on disk.
	raw, err := os.ReadFile(HashiCorpTargetManifestPath(directory))
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadHashiCorpTargetManifest(filepath.Clean(HashiCorpTargetManifestPath(directory)))
	if err != nil || len(loaded.Members) != len(fixture.target.Members) {
		t.Fatalf("target manifest changed: members=%d err=%v raw=%d", len(loaded.Members), err, len(raw))
	}
}
