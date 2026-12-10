//go:build linux

package hashicorpraft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func membershipPlanForTest(t *testing.T, revision uint64, previous string, previousMembers, bootstrap, members []Member) MembershipPlan {
	t.Helper()
	plan, err := newMembershipPlan("membership-test-cluster", "membership-test-group", revision, previous, previousMembers, bootstrap, members)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestMembershipPlanValidationAndRevisionChain(t *testing.T) {
	bootstrap := []Member{{ID: "node-1", Address: "127.0.0.1:21001"}, {ID: "node-2", Address: "127.0.0.1:21002"}}
	expanded := append(append([]Member(nil), bootstrap...), Member{ID: "node-3", Address: "127.0.0.1:21003"})
	plan := membershipPlanForTest(t, 1, "", nil, bootstrap, bootstrap)
	if err := plan.validateFor("membership-test-cluster", "membership-test-group", "node-1", bootstrap[0].Address, bootstrap, false); err != nil {
		t.Fatalf("valid plan: %v", err)
	}
	if err := plan.validateFor("other-cluster", "membership-test-group", "node-1", bootstrap[0].Address, bootstrap, false); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("foreign cluster err=%v", err)
	}
	if err := plan.validateFor("membership-test-cluster", "membership-test-group", "node-3", expanded[2].Address, bootstrap, false); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("local outside plan err=%v", err)
	}
	badBootstrap := append([]Member(nil), bootstrap...)
	badBootstrap[0].Address = "127.0.0.1:21999"
	if err := plan.validateFor("membership-test-cluster", "membership-test-group", "node-1", badBootstrap[0].Address, badBootstrap, false); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("bootstrap mismatch err=%v", err)
	}
	if err := plan.validateFor("membership-test-cluster", "membership-test-group", "node-1", bootstrap[0].Address, bootstrap, true); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("join bootstrap member err=%v", err)
	}

	dir := t.TempDir()
	if err := PublishMembershipPlan(dir, plan); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadMembershipPlan(dir)
	if err != nil || loaded == nil || loaded.Digest != plan.Digest {
		t.Fatalf("load plan=%+v err=%v", loaded, err)
	}
	if err := PublishMembershipPlan(dir, plan); err != nil {
		t.Fatalf("idempotent publish: %v", err)
	}
	next := membershipPlanForTest(t, 2, plan.Digest, bootstrap, bootstrap, expanded)
	if err := PublishMembershipPlan(dir, next); err != nil {
		t.Fatalf("publish successor: %v", err)
	}
	skip := membershipPlanForTest(t, 4, plan.Digest, bootstrap, bootstrap, expanded)
	if err := PublishMembershipPlan(dir, skip); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("skipped revision err=%v", err)
	}
	tampered := next
	tampered.Members = append([]MembershipMember(nil), next.Members...)
	tampered.Members[0].Address = "127.0.0.1:21999"
	if err := tampered.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("tampered plan err=%v", err)
	}
	if err := validateMembershipPlanSuccessor(plan, next); err != nil {
		t.Fatalf("valid successor: %v", err)
	}
	if err := validateMembershipPlanSuccessor(next, plan); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("reverse successor err=%v", err)
	}
	badPrevious := next
	badPrevious.PreviousMembers = append([]MembershipMember(nil), next.PreviousMembers...)
	badPrevious.PreviousMembers[0].Address = "127.0.0.1:21999"
	if err := validateMembershipPlanSuccessor(plan, badPrevious); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("previous-member mismatch err=%v", err)
	}
}

func TestMembershipPlanBindsAddedMemberIdentity(t *testing.T) {
	bootstrap := []Member{{ID: "node-1", Address: "127.0.0.1:21001"}, {ID: "node-2", Address: "127.0.0.1:21002"}}
	members := []MembershipMember{
		{ID: "node-1", Address: "127.0.0.1:21001", PeerNodeID: "raft:node-1", Incarnation: "inc-1", Epoch: 7},
		{ID: "node-2", Address: "127.0.0.1:21002", PeerNodeID: "raft:node-2", Incarnation: "inc-1", Epoch: 7},
		{ID: "node-3", Address: "127.0.0.1:21003", PeerNodeID: "raft:node-3", Incarnation: "inc-1", Epoch: 7},
	}
	plan, err := BuildMembershipPlanWithIdentities("membership-test-cluster", "membership-test-group", 1, nil, bootstrap, members, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := plan.EffectiveMember("node-3"); !ok || got.PeerNodeID != "raft:node-3" || got.Epoch != 7 {
		t.Fatalf("added member identity=%+v ok=%t", got, ok)
	}
	raw, err := json.Marshal(plan)
	if err != nil || !bytes.Contains(raw, []byte(`"peer_node_id":"raft:node-3"`)) {
		t.Fatalf("plan does not serialize the added identity: %s err=%v", raw, err)
	}

	incomplete := plan
	incomplete.Members = append([]MembershipMember(nil), plan.Members...)
	incomplete.Members[2].Incarnation = ""
	incomplete.Digest, err = incomplete.canonicalDigest()
	if err != nil {
		t.Fatal(err)
	}
	if err := incomplete.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("incomplete added identity err=%v", err)
	}
	duplicate := plan
	duplicate.Members = append([]MembershipMember(nil), plan.Members...)
	duplicate.Members[2].PeerNodeID = duplicate.Members[1].PeerNodeID
	duplicate.Digest, err = duplicate.canonicalDigest()
	if err != nil {
		t.Fatal(err)
	}
	if err := duplicate.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("duplicate peer identity err=%v", err)
	}
	tampered := plan
	tampered.Members = append([]MembershipMember(nil), plan.Members...)
	tampered.Members[2].PeerNodeID = "raft:tampered"
	if err := tampered.validate(); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("identity mutation escaped plan digest: %v", err)
	}
}

func TestMembershipPlanInstallRefreshesSnapshotProducerBinding(t *testing.T) {
	root := t.TempDir()
	addr := testTCPAddr(t)
	bootstrap := []Member{{ID: "node-1", Address: addr}, {ID: "node-2", Address: "127.0.0.1:21002"}}
	plan1 := membershipPlanForTest(t, 1, "", nil, bootstrap, bootstrap)
	if err := PublishMembershipPlan(root, plan1); err != nil {
		t.Fatal(err)
	}
	node, _ := openMembershipTestNode(t, root, "node-1", addr, bootstrap, plan1, false)
	defer func() { _ = node.Close() }()
	members := []MembershipMember{
		{ID: "node-1", Address: addr, PeerNodeID: "raft:membership-test", Incarnation: "membership-incarnation", Epoch: 1},
		{ID: "node-2", Address: "127.0.0.1:21002", PeerNodeID: "raft:node-2", Incarnation: "membership-incarnation", Epoch: 1},
	}
	plan2, err := BuildMembershipPlanWithIdentities("membership-test-cluster", "membership-test-group", 2, &plan1, bootstrap, members, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := node.InstallMembershipPlan(context.Background(), plan2); err != nil {
		t.Fatalf("install identity plan: %v", err)
	}
	node.fsm.snapshotPeerMu.RLock()
	peers := node.fsm.snapshotPeerNodeIDs
	node.fsm.snapshotPeerMu.RUnlock()
	if len(peers) != 2 || peers["node-1"] != "raft:membership-test" || peers["node-2"] != "raft:node-2" {
		t.Fatalf("snapshot producer binding after plan install = %v", peers)
	}
}

func TestMembershipPlanGatesEngineMembershipCalls(t *testing.T) {
	static := proposalTestNode(t, Hooks{
		Apply:   func(context.Context, *raft.Log) any { return nil },
		Capture: func(context.Context) ([]byte, error) { return []byte("state"), nil },
		Restore: func(context.Context, SnapshotMeta, []byte) error { return nil },
	})
	defer func() { _ = static.Close() }()
	if err := static.AddVoter(context.Background(), "node-2", "127.0.0.1:21999"); !errors.Is(err, ErrMembershipPlanRequired) {
		t.Fatalf("static add voter err=%v", err)
	}
	if err := static.RemoveServer(context.Background(), "node-1"); !errors.Is(err, ErrMembershipPlanRequired) {
		t.Fatalf("static remove server err=%v", err)
	}

	root := t.TempDir()
	addr := testTCPAddr(t)
	bootstrap := []Member{{ID: "node-1", Address: addr}}
	plan := membershipPlanForTest(t, 1, "", nil, bootstrap, bootstrap)
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := PublishMembershipPlan(root, plan); err != nil {
		t.Fatal(err)
	}
	node, _ := openMembershipTestNode(t, root, "node-1", addr, bootstrap, plan, false)
	defer func() { _ = node.Close() }()
	if err := node.AddVoter(context.Background(), "node-2", "127.0.0.1:21999"); !errors.Is(err, ErrMemberNotPlanned) {
		t.Fatalf("unplanned add voter err=%v", err)
	}
	if err := node.RemoveServer(context.Background(), "node-1"); !errors.Is(err, ErrMemberStillPlanned) {
		t.Fatalf("planned remove err=%v", err)
	}
}

func TestLeadershipTransferToPlannedVoter(t *testing.T) {
	root := t.TempDir()
	ids := []string{"node-1", "node-2", "node-3"}
	addrs := []string{testTCPAddr(t), testTCPAddr(t), testTCPAddr(t)}
	bootstrap := make([]Member, len(ids))
	for i := range ids {
		bootstrap[i] = Member{ID: ids[i], Address: addrs[i]}
	}
	plan := membershipPlanForTest(t, 1, "", nil, bootstrap, bootstrap)
	nodes := make([]*Node, len(ids))
	for i := range ids {
		dir := root + "/" + ids[i]
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := PublishMembershipPlan(dir, plan); err != nil {
			t.Fatal(err)
		}
		nodes[i], _ = openMembershipTestNode(t, dir, ids[i], addrs[i], bootstrap, plan, false)
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			if node != nil {
				_ = node.Close()
			}
		}
	})
	leader := waitMembershipLeader(t, nodes)
	localID := leader.Status().NodeID
	if err := leader.TransferLeadership(context.Background(), localID); !errors.Is(err, ErrMembershipPlan) {
		t.Fatalf("local leadership transfer err=%v", err)
	}
	if err := leader.TransferLeadership(context.Background(), "node-missing"); !errors.Is(err, ErrMemberNotPlanned) {
		t.Fatalf("unplanned leadership transfer err=%v", err)
	}
	targetID := ""
	for _, id := range ids {
		if id != localID {
			targetID = id
			break
		}
	}
	var target *Node
	for _, node := range nodes {
		if node.Status().NodeID == targetID {
			target = node
		}
	}
	if target == nil {
		t.Fatalf("target %s node not found", targetID)
	}
	if err := leader.TransferLeadership(context.Background(), targetID); err != nil {
		t.Fatalf("transfer leadership to %s: %v", targetID, err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		status := target.Status()
		if status.State == "Leader" && status.LeaderID == targetID {
			if _, err := target.Propose(context.Background(), []byte("after-transfer")); err != nil {
				t.Fatalf("propose after leadership transfer: %v", err)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("target %s did not become leader: %+v", targetID, target.Status())
}

type membershipTestFSM struct {
	mu    sync.Mutex
	state map[string]string
}

func (s *membershipTestFSM) hooks() Hooks {
	return Hooks{
		Apply: func(_ context.Context, log *raft.Log) any {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.state[string(log.Data)] = fmt.Sprintf("%d", log.Index)
			return nil
		},
		Capture: func(context.Context) ([]byte, error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return json.Marshal(s.state)
		},
		Restore: func(_ context.Context, _ SnapshotMeta, payload []byte) error {
			state := make(map[string]string)
			if err := json.Unmarshal(payload, &state); err != nil {
				return err
			}
			s.mu.Lock()
			s.state = state
			s.mu.Unlock()
			return nil
		},
	}
}

func (s *membershipTestFSM) has(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.state[key]
	return ok
}

func openMembershipTestNode(t *testing.T, dir, id, addr string, bootstrap []Member, plan MembershipPlan, join bool) (*Node, *membershipTestFSM) {
	t.Helper()
	fsm := &membershipTestFSM{state: make(map[string]string)}
	node, err := Open(Options{
		Dir: dir, ClusterID: "membership-test-cluster", NodeID: id,
		PeerNodeID: "raft:membership-test", Incarnation: "membership-incarnation", Epoch: 1,
		GroupID: "membership-test-group", Generation: 1, Bind: addr, Advertise: addr,
		Members: bootstrap, Membership: &plan, JoinExisting: join,
		HeartbeatTimeout: 100 * time.Millisecond, ElectionTimeout: 100 * time.Millisecond,
		LeaderLease: 50 * time.Millisecond, CommitTimeout: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(context.Background(), fsm.hooks()); err != nil {
		_ = node.Close()
		t.Fatalf("start %s: %v", id, err)
	}
	return node, fsm
}

func waitMembershipLeader(t *testing.T, nodes []*Node) *Node {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []*Node
		for _, node := range nodes {
			if node.Status().State == "Leader" {
				leaders = append(leaders, node)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, node := range nodes {
		t.Logf("node status: %+v", node.Status())
	}
	t.Fatal("membership cluster did not elect one leader")
	return nil
}

func waitMembershipConfig(t *testing.T, node *Node, count int) []Member {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last []Member
	var lastErr error
	for time.Now().Before(deadline) {
		last, lastErr = node.Configuration(context.Background())
		if lastErr == nil && len(last) == count {
			return last
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("configuration count %d: last=%v err=%v", count, last, lastErr)
	return nil
}

func waitMembershipState(t *testing.T, fsm *membershipTestFSM, key string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if fsm.has(key) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("state %q was not applied", key)
}

// TestMembershipPlanAddRemoveAndRestart exercises a planned add and removal
// entirely through the Raft configuration log. All nodes first restart with a
// plan that adds node-4, node-4 joins without bootstrapping, the leader adds it
// as a voter, and a later plan removes node-1. The test then restarts a
// survivor from its durable directory and proves it catches up under the new
// configuration. It is an in-process adapter test, not a process/SIGKILL drill.
func TestMembershipPlanAddRemoveAndRestart(t *testing.T) {
	root := t.TempDir()
	addrs := []string{testTCPAddr(t), testTCPAddr(t), testTCPAddr(t), testTCPAddr(t)}
	ids := []string{"node-1", "node-2", "node-3", "node-4"}
	bootstrap := []Member{
		{ID: ids[0], Address: addrs[0]}, {ID: ids[1], Address: addrs[1]}, {ID: ids[2], Address: addrs[2]},
	}
	plan1 := membershipPlanForTest(t, 1, "", nil, bootstrap, bootstrap)
	expanded := append(append([]Member(nil), bootstrap...), Member{ID: ids[3], Address: addrs[3]})
	plan2 := membershipPlanForTest(t, 2, plan1.Digest, bootstrap, bootstrap, expanded)

	dirs := make([]string, 4)
	for i := range dirs {
		dirs[i] = fmt.Sprintf("%s/%s", root, ids[i])
		if err := os.MkdirAll(dirs[i], 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := PublishMembershipPlan(dirs[i], plan1); err != nil {
			t.Fatal(err)
		}
	}
	nodes := make([]*Node, 3)
	fsms := make([]*membershipTestFSM, 3)
	for i := 0; i < 3; i++ {
		nodes[i], fsms[i] = openMembershipTestNode(t, dirs[i], ids[i], addrs[i], bootstrap, plan1, false)
	}
	defer func() {
		for _, node := range nodes {
			if node != nil {
				_ = node.Close()
			}
		}
	}()
	leader := waitMembershipLeader(t, nodes)
	if _, err := leader.Propose(context.Background(), []byte("before-plan")); err != nil {
		t.Fatal(err)
	}
	for _, fsm := range fsms {
		waitMembershipState(t, fsm, "before-plan")
	}

	for i := 0; i < 3; i++ {
		if err := nodes[i].InstallMembershipPlan(context.Background(), plan2); err != nil {
			t.Fatalf("install plan2 on %s: %v", ids[i], err)
		}
		if got := nodes[i].MembershipPlan(); got == nil || got.Digest != plan2.Digest {
			t.Fatalf("live plan on %s = %+v, want revision %d", ids[i], got, plan2.Revision)
		}
	}
	if err := PublishMembershipPlan(dirs[3], plan2); err != nil {
		t.Fatal(err)
	}
	node4, fsm4 := openMembershipTestNode(t, dirs[3], ids[3], addrs[3], bootstrap, plan2, true)
	nodes = append(nodes, node4)
	fsms = append(fsms, fsm4)
	leader = waitMembershipLeader(t, nodes[:3])
	if err := leader.AddVoter(context.Background(), ids[3], addrs[3]); err != nil {
		t.Fatalf("add voter: %v", err)
	}
	waitMembershipConfig(t, leader, 4)
	if _, err := leader.Propose(context.Background(), []byte("after-add")); err != nil {
		t.Fatal(err)
	}
	for _, fsm := range fsms {
		waitMembershipState(t, fsm, "after-add")
	}

	if err := nodes[0].Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	plan3 := membershipPlanForTest(t, 3, plan2.Digest, expanded, bootstrap, []Member{
		{ID: ids[1], Address: addrs[1]}, {ID: ids[2], Address: addrs[2]}, {ID: ids[3], Address: addrs[3]},
	})
	remaining := make([]*Node, 0, 3)
	for _, i := range []int{1, 2, 3} {
		if err := nodes[i].InstallMembershipPlan(context.Background(), plan3); err != nil {
			t.Fatalf("install plan3 on %s: %v", ids[i], err)
		}
		if got := nodes[i].MembershipPlan(); got == nil || got.Digest != plan3.Digest {
			t.Fatalf("live plan on %s = %+v, want revision %d", ids[i], got, plan3.Revision)
		}
		remaining = append(remaining, nodes[i])
	}
	nodes = remaining
	leader = waitMembershipLeader(t, nodes)
	if err := leader.RemoveServer(context.Background(), ids[0]); err != nil {
		t.Fatalf("remove server: %v", err)
	}
	members := waitMembershipConfig(t, leader, 3)
	for _, member := range members {
		if member.ID == ids[0] {
			t.Fatalf("removed member still in configuration: %v", members)
		}
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	if _, err := leader.Propose(context.Background(), []byte("after-remove")); err != nil {
		t.Fatal(err)
	}
	// Restart a survivor from its durable directory under the same plan and
	// prove a new proposal still reaches it.
	restartIndex := 0
	if nodes[restartIndex] == leader {
		restartIndex = 1
	}
	target := nodes[restartIndex]
	if err := target.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted, restartedFSM := openMembershipTestNode(t, dirs[restartIndex+1], ids[restartIndex+1], addrs[restartIndex+1], bootstrap, plan3, ids[restartIndex+1] == ids[3])
	nodes[restartIndex] = restarted
	if _, err := leader.Propose(context.Background(), []byte("after-restart")); err != nil {
		t.Fatal(err)
	}
	waitMembershipState(t, restartedFSM, "after-restart")
}
