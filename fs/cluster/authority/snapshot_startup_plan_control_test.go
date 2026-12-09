package authority

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestStartupInstallControlAcceptsPlanAddedFenceSource covers the real
// four-member started-rollback failure found when meta-4, a voter introduced
// by the live membership plan, won leadership and installed the durable
// migration fence. Cold startup replays that install command from the retained
// Raft tail against the immutable three-member target manifest. The control
// source must therefore be validated against the complete plan history, not
// only hashicorp-target.json's original three members.
func TestStartupInstallControlAcceptsPlanAddedFenceSource(t *testing.T) {
	ctx := context.Background()
	first := Entry{Sequence: 1, Epoch: 7, Incarnation: "generation", Domain: "domain", Payload: []byte("one")}
	first.Hash = entryHash(first)
	second := Entry{Sequence: 2, Epoch: 7, Incarnation: "generation", Domain: "domain", Payload: []byte("two"), Previous: first.Hash}
	second.Hash = entryHash(second)
	secondData, err := EncodeCommand(second)
	if err != nil {
		t.Fatal(err)
	}
	fence := testMigrationFence()
	fence.Source = MigrationCut{
		Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		ClusterID: "cluster", NodeID: "meta-4", Incarnation: "generation", Epoch: 7,
		Last: 2, Committed: 2, Applied: 2, HeadHash: second.Hash,
	}
	command := migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion,
		Operation: migrationFenceCommandInstall, Fence: &fence}
	installData, err := json.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	logs := []raft.Log{
		{Index: 2, Term: 1, Type: raft.LogCommand, Data: secondData},
		{Index: 3, Term: 1, Type: raft.LogCommand, Data: installData},
	}
	image := AuthoritySnapshotImage{Last: 1, HeadHash: first.Hash}
	_, digest := raftLogIdentity(&logs[1])
	record, err := migrationFenceCommandRecord(command, migrationFenceControlMetadata{Index: 3, Term: 1, PayloadSHA256: digest}, consensusEngine{ID: EngineHashiCorpRaft, Version: EngineVersionV1})
	if err != nil {
		t.Fatal(err)
	}
	fenceCopy := fence
	cut := startupReplayCut{fence: &fenceCopy, control: record.snapshot()}
	newAuthority := func(plan *hashicorpraft.MembershipPlan) *Authority {
		return &Authority{cfg: Config{ClusterID: "cluster", Incarnation: "generation", Epoch: 7, MaxEntryBytes: 1 << 20,
			Hashicorp: &HashicorpConfig{Members: []hashicorpraft.Member{{ID: "meta-1"}}, Membership: plan}}}
	}
	plan := &hashicorpraft.MembershipPlan{ClusterID: "cluster", GroupID: "group", Revision: 1,
		Members: []hashicorpraft.MembershipMember{
			{ID: "meta-1", Address: "127.0.0.1:1"},
			{ID: "meta-4", Address: "127.0.0.1:4"},
		}}
	permit, err := newAuthority(plan).validateStartupControlTail(ctx, image, cut, logs, raftFSMWatermark{})
	if err != nil {
		t.Fatalf("plan-added fence source was rejected: %v", err)
	}
	if permit == nil || len(permit.logs) != 1 {
		t.Fatalf("plan-added fence source produced an incomplete permit: %+v", permit)
	}
	if _, err := newAuthority(nil).validateStartupControlTail(ctx, image, cut, logs, raftFSMWatermark{}); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("static identity accepted a fence from a member outside hashicorp-target.json: %v", err)
	}
	unrelated := *plan
	unrelated.Members = []hashicorpraft.MembershipMember{{ID: "meta-1", Address: "127.0.0.1:1"}, {ID: "meta-9", Address: "127.0.0.1:9"}}
	if _, err := newAuthority(&unrelated).validateStartupControlTail(ctx, image, cut, logs, raftFSMWatermark{}); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("unrelated plan accepted a fence from meta-4: %v", err)
	}
}

// TestStartupControlSourceMemberUsesPlanHistory keeps the membership predicate
// explicit: a plan-widened runtime recognizes its current voters and the
// previous revision history, while a static runtime keeps the immutable target
// set and rejects unknown producers.
func TestStartupControlSourceMemberUsesPlanHistory(t *testing.T) {
	plan := &hashicorpraft.MembershipPlan{
		Members:         []hashicorpraft.MembershipMember{{ID: "meta-4"}},
		PreviousMembers: []hashicorpraft.MembershipMember{{ID: "meta-3"}},
	}
	a := &Authority{cfg: Config{Hashicorp: &HashicorpConfig{
		Members:    []hashicorpraft.Member{{ID: "meta-1"}},
		Membership: plan,
	}}}
	for _, id := range []string{"meta-4", "meta-3"} {
		if !a.hashicorpControlSourceMember(id) {
			t.Fatalf("planned member %q was not recognized", id)
		}
	}
	for _, id := range []string{"meta-1", "meta-9", ""} {
		if a.hashicorpControlSourceMember(id) {
			t.Fatalf("plan history accepted non-plan source %q", id)
		}
	}
	withoutPlan := &Authority{cfg: Config{Hashicorp: &HashicorpConfig{Members: []hashicorpraft.Member{{ID: "meta-1"}, {ID: "meta-2"}}}}}
	if !withoutPlan.hashicorpControlSourceMember("meta-2") || withoutPlan.hashicorpControlSourceMember("meta-4") {
		t.Fatal("static control membership changed")
	}
}
