//go:build linux

package authority

import (
	"fmt"
	"maps"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestAuthorityHashiCorpNetNSMajorityIsolation is an explicit opt-in test for
// a real Linux network namespace topology. It owns a private bridge and three
// veth pairs, so a partition is created by taking down one namespace's own
// interface; it never changes the host firewall or routes. The normal test
// suite skips this test because netns creation requires root and can be
// unavailable in constrained CI.
func TestAuthorityHashiCorpNetNSMajorityIsolation(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	if os.Getenv("COMPACTFS_AUTHORITY_NETNS") != "1" {
		t.Skip("set COMPACTFS_AUTHORITY_NETNS=1 for the owned Linux netns/veth test")
	}
	if os.Geteuid() != 0 {
		t.Skip("owned netns test requires root")
	}
	harness := newAuthorityHCNetNS(t, 3)
	ids := []string{"netns-authority-1", "netns-authority-2", "netns-authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, harness.root, ids)
	members := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		members[i] = hashicorpraft.Member{ID: id, Address: harness.address(i)}
	}
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		directory := harness.path(id)
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: "authority-hashicorp-netns", NodeID: id,
			PeerNodeID: "raft:authority-hashicorp-netns", Incarnation: "netns-generation", Epoch: 11,
			GroupID: "authority-hashicorp-netns-group", Generation: 5,
			Bind: harness.address(i), Advertise: harness.address(i), NetNS: harness.namespaces[i],
			ServerName: "authority-hashicorp-test", Members: members,
			CertFile: harness.path(ids[i] + ".crt"), KeyFile: harness.path(ids[i] + ".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
		}
	}
	processes := make(map[string]*authorityHCProcess, len(specs))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	leaderID := leader.spec.NodeID
	commitAuthorityHCNetNSTransact(t, leader, 100, 1, `{"key":"netns:initial","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, processes, 1, 30*time.Second)

	// A single isolated follower must remain alive while the two-node majority
	// continues committing. Its stdin control path still works because it is
	// local to the test process; only its Raft veth is down.
	followerID := ""
	for _, spec := range specs {
		if spec.NodeID != leaderID {
			followerID = spec.NodeID
			break
		}
	}
	followerIndex := authorityHCNetNSIndex(specs, followerID)
	harness.setBlocked(followerIndex, true)
	requireAuthorityHCProcessAlive(t, processes[followerID])
	requireAuthorityHCProcessAlive(t, processes[leaderID])
	otherID := ""
	for _, spec := range specs {
		if spec.NodeID != leaderID && spec.NodeID != followerID {
			otherID = spec.NodeID
			break
		}
	}
	majority := map[string]*authorityHCProcess{leaderID: processes[leaderID], otherID: processes[otherID]}
	commitAuthorityHCNetNSTransact(t, leader, 101, 2, `{"key":"netns:majority","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, majority, 2, 30*time.Second)
	requireAuthorityHCProcessAlive(t, processes[followerID])
	isolatedStatus := mustAuthorityHCStatus(t, processes[followerID])
	if isolatedStatus.Status.Last >= 2 {
		t.Fatalf("isolated follower %s advanced during partition: %+v", followerID, isolatedStatus.Status)
	}
	harness.setBlocked(followerIndex, false)
	requireAuthorityHCProcessAlive(t, processes[followerID])
	waitAuthorityHCNetNSSubset(t, processes, 2, 30*time.Second)

	// Removing both followers leaves the former leader without a majority. A
	// A proposal may be reported indeterminate, but it must never be acknowledged
	// as a committed Authority transaction. Wait for the local serving state to
	// lose Active before sending the mutation so a transient transport error
	// cannot masquerade as the majority gate.
	for i, spec := range specs {
		if spec.NodeID != leaderID {
			harness.setBlocked(i, true)
		}
	}
	waitAuthorityHCNetNSInactive(t, leader, 8*time.Second)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	response := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 102, Op: "transact", Domain: "namespace", Payload: `{"key":"netns:no-majority","value":"must-not-commit"}`})
	if response.Result != nil || response.Error == "" || (!response.NotLeader && !response.NotReady && !response.Indeterminate) {
		t.Fatalf("single node acknowledged write without majority: %+v", response)
	}
	for i, spec := range specs {
		if spec.NodeID != leaderID {
			harness.setBlocked(i, false)
		}
	}
	waitAuthorityHCNetNSSubset(t, processes, 2, 30*time.Second)
	if status := mustAuthorityHCStatus(t, leader); status.Status.Last != 2 {
		t.Fatalf("no-majority proposal changed leader cut: %+v", status.Status)
	}

	// Isolate the old leader and let the remaining two voters elect a new one.
	leaderIndex := authorityHCNetNSIndex(specs, leaderID)
	oldLeader := processes[leaderID]
	harness.setBlocked(leaderIndex, true)
	waitAuthorityHCNetNSInactive(t, oldLeader, 15*time.Second)
	requireAuthorityHCProcessAlive(t, oldLeader)
	for id, process := range processes {
		if id != leaderID {
			requireAuthorityHCProcessAlive(t, process)
		}
	}
	stale := mustAuthorityHCCall(t, oldLeader, authorityHCRequest{
		ID: 104, Op: "transact", Domain: "namespace", Payload: `{"key":"netns:isolated-old-leader","value":"must-not-commit"}`,
	})
	if stale.Result != nil || stale.Error == "" || (!stale.NotLeader && !stale.NotReady && !stale.Indeterminate) {
		t.Fatalf("isolated old leader acknowledged mutation: %+v", stale)
	}
	remaining := map[string]*authorityHCProcess{}
	for id, process := range processes {
		if id != leaderID {
			remaining[id] = process
		}
	}
	newLeader := waitAuthorityHCLeader(t, remaining, 50*time.Second)
	commitAuthorityHCNetNSTransact(t, newLeader, 103, 3, `{"key":"netns:new-leader","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, remaining, 3, 30*time.Second)
	// Reconnect the old process while it is still alive, before allowing its
	// stale state to catch up. Its local control path must fail closed as soon
	// as the new term is visible; a stale leader must never append a fourth
	// mutation merely because its veth came back.
	harness.setBlocked(leaderIndex, false)
	requireAuthorityHCProcessAlive(t, oldLeader)
	rejoined := mustAuthorityHCCall(t, oldLeader, authorityHCRequest{
		ID: 105, Op: "transact", Domain: "namespace", Payload: `{"key":"netns:stale-rejoin","value":"must-not-commit"}`,
	})
	if rejoined.Result != nil || rejoined.Error == "" || (!rejoined.NotLeader && !rejoined.NotReady && !rejoined.Indeterminate) {
		t.Fatalf("reconnected stale leader acknowledged mutation: %+v", rejoined)
	}
	for id, process := range processes {
		status := mustAuthorityHCStatus(t, process)
		if status.Status.Last > 3 || status.Status.Committed > 3 || status.Status.Applied > 3 {
			t.Fatalf("stale rejoin changed %s beyond replacement cut: %+v", id, status.Status)
		}
	}
	waitAuthorityHCNetNSSubset(t, processes, 3, 40*time.Second)
	if recovered := mustAuthorityHCStatus(t, processes[leaderID]); recovered.Status.Last != 3 {
		t.Fatalf("isolated old leader did not catch up: %+v", recovered.Status)
	}
}

// TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill exercises the fence
// control command across three real Authority processes. The leader is killed
// only after the fence has committed; a replacement must inherit the fence,
// reject both reads and writes, and clear it through a fresh quorum before
// activation resumes. This is an opt-in same-host netns/veth test.
func TestAuthorityHashiCorpNetNSMigrationFenceLeaderKill(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	if os.Getenv("COMPACTFS_AUTHORITY_NETNS") != "1" || os.Geteuid() != 0 {
		t.Skip("set COMPACTFS_AUTHORITY_NETNS=1 as root for the owned netns test")
	}
	harness := newAuthorityHCNetNS(t, 3)
	ids := []string{"fence-kill-authority-1", "fence-kill-authority-2", "fence-kill-authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, harness.root, ids)
	members := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		members[i] = hashicorpraft.Member{ID: id, Address: harness.address(i)}
	}
	specs := make([]authorityHCProcessSpec, len(ids))
	processes := make(map[string]*authorityHCProcess, len(ids))
	for i, id := range ids {
		directory := harness.path(id)
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: "authority-hashicorp-fence-kill", NodeID: id,
			PeerNodeID: "raft:authority-hashicorp-fence-kill", Incarnation: "fence-kill-generation", Epoch: 17,
			GroupID: "authority-hashicorp-fence-kill-group", Generation: 9,
			Bind: harness.address(i), Advertise: harness.address(i), NetNS: harness.namespaces[i],
			ServerName: "authority-hashicorp-test", Members: members,
			CertFile: harness.path(id + ".crt"), KeyFile: harness.path(id + ".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
		}
		processes[id] = startAuthorityHCProcess(t, specs[i])
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	commitAuthorityHCNetNSTransact(t, leader, 301, 1, `{"key":"fence-kill:initial","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, processes, 1, 30*time.Second)
	cut := mustAuthorityHCStatus(t, leader).Status
	fence := MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: "77777777777777777777777777777777", AuthorityMigrationID: "88888888888888888888888888888888",
		NativeMigrationID: "99999999999999999999999999999999",
		Destination:       MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Source: MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
			ClusterID: cut.ClusterID, NodeID: cut.NodeID, Incarnation: cut.Incarnation, Epoch: cut.Epoch,
			Last: cut.Last, Committed: cut.Committed, Applied: cut.Applied, HeadHash: cut.HeadHash},
	}
	installed := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 302, Op: "install-fence", Fence: &fence})
	if installed.Error != "" || installed.FenceAfter == nil || *installed.FenceAfter != fence {
		t.Fatalf("fence install failed before leader kill: %+v", installed)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		all := true
		for id, process := range processes {
			if id == leader.spec.NodeID {
				continue
			}
			response := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 303, Op: "status"})
			if response.FenceAfter == nil || *response.FenceAfter != fence {
				all = false
				break
			}
		}
		if all {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for id, process := range processes {
		if id != leader.spec.NodeID {
			response := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 304, Op: "status"})
			if response.FenceAfter == nil || *response.FenceAfter != fence {
				t.Fatalf("follower %s did not apply replicated fence: %+v", id, response)
			}
			requireAuthorityHCProcessAlive(t, process)
		}
	}
	oldLeaderID := leader.spec.NodeID
	leader.kill()
	delete(processes, oldLeaderID)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	newLeader := waitAuthorityHCFencedLeader(t, processes, 40*time.Second)
	for id, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
		status := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 305, Op: "status"})
		if status.FenceAfter == nil || *status.FenceAfter != fence {
			t.Fatalf("replacement member %s lost replicated fence: %+v", id, status)
		}
		check := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 306, Op: "check"})
		if check.Error == "" || check.Result != nil || !strings.Contains(check.Error, ErrMigrationFenced.Error()) {
			t.Fatalf("member %s admitted fenced check: %+v", id, check)
		}
		write := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 307, Op: "transact", Domain: "namespace", Payload: `{"key":"fence-kill:blocked","value":"must-not-commit"}`})
		if write.Error == "" || write.Result != nil || !strings.Contains(write.Error, ErrMigrationFenced.Error()) {
			t.Fatalf("member %s admitted fenced write: %+v", id, write)
		}
	}
	cleared := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 308, Op: "clear-fence", MigrationID: fence.MigrationID})
	if cleared.Error != "" || cleared.FenceAfter != nil {
		t.Fatalf("replacement leader clear failed: %+v", cleared)
	}
	deadline = time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		all := true
		for id, process := range processes {
			response := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 309, Op: "status"})
			if response.FenceAfter != nil || (id == newLeader.spec.NodeID && !response.Status.Active) {
				all = false
				break
			}
		}
		if all {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for id, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
		status := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 310, Op: "status"})
		if status.FenceAfter != nil || (id == newLeader.spec.NodeID && !status.Status.Active) {
			t.Fatalf("member %s did not reactivate after quorum clear: %+v", id, status)
		}
	}
	commitAuthorityHCNetNSTransact(t, newLeader, 311, 2, `{"key":"fence-kill:after-clear","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, processes, 2, 30*time.Second)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
}

func waitAuthorityHCFencedLeader(t *testing.T, processes map[string]*authorityHCProcess, timeout time.Duration) *authorityHCProcess {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*authorityHCProcess
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err == nil && response.HashiCorp.State == "Leader" {
				leaders = append(leaders, process)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("multiple fenced HashiCorp leaders: %s", authorityHCDiagnostics(processes))
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no fenced HashiCorp leader within %s: %s", timeout, authorityHCDiagnostics(processes))
	return nil
}

// The longer timers below belong only to this fixture. Every rejected probe
// starts and finishes while the local engine still believes it is leader, so
// expiration of the upstream leader lease cannot substitute for a new quorum.
func TestAuthorityHashiCorpNetNSReadAdmissionBeforeLeaseExpiry(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	if os.Getenv("COMPACTFS_AUTHORITY_NETNS") != "1" || os.Geteuid() != 0 {
		t.Skip("set COMPACTFS_AUTHORITY_NETNS=1 as root for the owned netns test")
	}
	harness := newAuthorityHCNetNS(t, 3)
	ids := []string{"read-authority-1", "read-authority-2", "read-authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, harness.root, ids)
	members := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		members[i] = hashicorpraft.Member{ID: id, Address: harness.address(i)}
	}
	specs := make([]authorityHCProcessSpec, len(ids))
	processes := make(map[string]*authorityHCProcess, len(ids))
	for i, id := range ids {
		directory := harness.path(id)
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: "authority-hashicorp-read", NodeID: id,
			PeerNodeID: "raft:authority-hashicorp-read", Incarnation: "read-generation", Epoch: 13,
			GroupID: "authority-hashicorp-read-group", Generation: 7,
			Bind: harness.address(i), Advertise: harness.address(i), NetNS: harness.namespaces[i],
			ServerName: "authority-hashicorp-test", Members: members,
			CertFile: harness.path(id + ".crt"), KeyFile: harness.path(id + ".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
			Heartbeat: 4 * time.Second, Election: 4 * time.Second, LeaderLease: 3 * time.Second,
		}
		processes[id] = startAuthorityHCProcess(t, specs[i])
	}
	leader := waitAuthorityHCLeader(t, processes, 25*time.Second)
	commitAuthorityHCNetNSTransact(t, leader, 200, 1, `{"key":"read:initial","value":"committed"}`)
	waitAuthorityHCNetNSSubset(t, processes, 1, 15*time.Second)
	const probeTimeout = 200 * time.Millisecond
	readOps := []string{"check", "view", "leader-barrier"}
	assertCut := func(got, want Status) {
		t.Helper()
		if got.Last != want.Last || got.Committed != want.Committed || got.Applied != want.Applied ||
			got.HeadHash != want.HeadHash || !maps.Equal(got.DomainApplied, want.DomainApplied) {
			t.Fatalf("read changed application cut: got=%+v want=%+v", got, want)
		}
	}
	freshReads := func(process *authorityHCProcess) {
		t.Helper()
		for _, op := range readOps {
			response := mustAuthorityHCCall(t, process, authorityHCRequest{ID: 201, Op: op})
			if response.Error != "" || !response.EntryStatus.Active || !response.Status.Active ||
				response.EntryHashiCorp.State != "Leader" || response.HashiCorp.State != "Leader" ||
				response.HashiCorp.Term != response.EntryHashiCorp.Term ||
				response.HashiCorp.Last <= response.EntryHashiCorp.Last || response.HashiCorp.Commit < response.HashiCorp.Last {
				t.Fatalf("%s did not complete a new quorum barrier: %+v", op, response)
			}
			wantCallbacks := 0
			if op == "view" {
				wantCallbacks = 1
				if response.ViewStatus == nil {
					t.Fatal("successful view omitted its callback cut")
				}
				assertCut(*response.ViewStatus, response.EntryStatus)
			}
			if response.ViewCallbacks != wantCallbacks {
				t.Fatalf("%s callback count=%d want=%d", op, response.ViewCallbacks, wantCallbacks)
			}
			assertCut(response.Status, response.EntryStatus)
			t.Logf("fresh %s node=%s term=%d raft=%d->%d commit=%d callbacks=%d", op, process.spec.NodeID,
				response.HashiCorp.Term, response.EntryHashiCorp.Last, response.HashiCorp.Last, response.HashiCorp.Commit, response.ViewCallbacks)
		}
	}
	earlyRejected := func(response authorityHCResponse, active bool) {
		t.Helper()
		if response.EntryHashiCorp.State != "Leader" || response.HashiCorp.State != "Leader" ||
			response.EntryHashiCorp.LeaderID != leader.spec.NodeID || response.HashiCorp.LeaderID != leader.spec.NodeID ||
			response.HashiCorp.Term != response.EntryHashiCorp.Term ||
			response.EntryStatus.Term != response.EntryHashiCorp.Term || response.Status.Term != response.HashiCorp.Term ||
			response.EntryStatus.Active != active || response.Status.Active != active {
			t.Fatalf("probe escaped the pre-expiry leader window (active=%t): %+v", active, response)
		}
		if response.Error == "" || !response.NotLeader || !response.DeadlineExceeded || response.ViewCallbacks != 0 || response.ViewStatus != nil {
			t.Fatalf("no-majority probe was not rejected by the live quorum wait: %+v", response)
		}
		assertCut(response.Status, response.EntryStatus)
		t.Logf("early rejection op=%s node=%s term=%d active=%t->%t raft=%d->%d commit=%d callbacks=%d error=%s",
			response.Op, leader.spec.NodeID, response.HashiCorp.Term, response.EntryStatus.Active, response.Status.Active,
			response.EntryHashiCorp.Last, response.HashiCorp.Last, response.HashiCorp.Commit, response.ViewCallbacks, response.Error)
	}
	blockFollowers := func(blocked bool) {
		for i, spec := range specs {
			if spec.NodeID != leader.spec.NodeID {
				harness.setBlocked(i, blocked)
			}
		}
	}
	freshReads(leader)
	cut := mustAuthorityHCStatus(t, leader).Status
	fence := MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: "44444444444444444444444444444444", AuthorityMigrationID: "55555555555555555555555555555555",
		NativeMigrationID: "66666666666666666666666666666666",
		Destination:       MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Source: MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
			ClusterID: cut.ClusterID, NodeID: cut.NodeID, Incarnation: cut.Incarnation, Epoch: cut.Epoch,
			Last: cut.Last, Committed: cut.Committed, Applied: cut.Applied, HeadHash: cut.HeadHash},
	}
	blockFollowers(true)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	for _, op := range readOps {
		earlyRejected(mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 202, Op: op, Timeout: probeTimeout}), true)
	}
	failedInstall := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 203, Op: "install-fence", Fence: &fence, Timeout: probeTimeout})
	earlyRejected(failedInstall, true)
	if failedInstall.FenceBefore != nil || failedInstall.FenceAfter != nil {
		t.Fatalf("no-majority first install changed fence: %+v", failedInstall)
	}
	blockFollowers(false)
	freshReads(leader)
	installed := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 204, Op: "install-fence", Fence: &fence})
	if installed.Error != "" || installed.FenceBefore != nil || installed.FenceAfter == nil || *installed.FenceAfter != fence || installed.Status.Active {
		t.Fatalf("healthy fence install failed: %+v", installed)
	}
	blockFollowers(true)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	// A retry must re-establish quorum even when the exact fence is already
	// durable. A local record cannot become fresh operator evidence while this
	// leader is isolated.
	isolateRetry := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 205, Op: "install-fence", Fence: &fence, Timeout: probeTimeout})
	if isolateRetry.Error == "" || isolateRetry.FenceBefore == nil || isolateRetry.FenceAfter == nil ||
		*isolateRetry.FenceBefore != fence || *isolateRetry.FenceAfter != fence {
		t.Fatalf("isolated identical fence retry was accepted: %+v", isolateRetry)
	}
	blockFollowers(false)
	idempotent := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 206, Op: "install-fence", Fence: &fence})
	if idempotent.Error != "" || idempotent.FenceBefore == nil || idempotent.FenceAfter == nil ||
		*idempotent.FenceBefore != fence || *idempotent.FenceAfter != fence {
		t.Fatalf("healthy identical fence retry lost idempotence: %+v", idempotent)
	}
	blockFollowers(true)
	failedClear := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 207, Op: "clear-fence", MigrationID: fence.MigrationID, Timeout: probeTimeout})
	earlyRejected(failedClear, false)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	if failedClear.FenceBefore == nil || failedClear.FenceAfter == nil || *failedClear.FenceBefore != fence || *failedClear.FenceAfter != fence {
		t.Fatalf("no-majority clear changed durable fence: %+v", failedClear)
	}
	blockFollowers(false)
	cleared := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 208, Op: "clear-fence", MigrationID: fence.MigrationID})
	if cleared.Error != "" || cleared.FenceBefore == nil || *cleared.FenceBefore != fence || cleared.FenceAfter != nil {
		t.Fatalf("healthy clear failed: %+v", cleared)
	}
	if reactivated := waitAuthorityHCLeader(t, processes, 15*time.Second); reactivated != leader || mustAuthorityHCStatus(t, leader).Status.Activation <= cut.Activation {
		t.Fatal("clear did not reactivate the same leader with a new generation")
	}
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	freshReads(leader)

	// This partition leaves the two followers connected. The old leader must
	// reject a new read even before it learns about their replacement election.
	leaderIndex := authorityHCNetNSIndex(specs, leader.spec.NodeID)
	harness.setBlocked(leaderIndex, true)
	requireAuthorityHCProcessAlive(t, leader)
	earlyRejected(mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 209, Op: "view", Timeout: probeTimeout}), true)
	remaining := make(map[string]*authorityHCProcess)
	for id, process := range processes {
		if process != leader {
			requireAuthorityHCProcessAlive(t, process)
			remaining[id] = process
		}
	}
	replacement := waitAuthorityHCLeader(t, remaining, 25*time.Second)
	for _, process := range remaining {
		requireAuthorityHCProcessAlive(t, process)
	}
	if mustAuthorityHCStatus(t, replacement).HashiCorp.Term <= cut.Term {
		t.Fatal("replacement leader did not advance the term")
	}
	commitAuthorityHCNetNSTransact(t, replacement, 209, 2, `{"key":"read:replacement","value":"committed"}`)
	freshReads(replacement)
	stale := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 210, Op: "view", Timeout: probeTimeout})
	if stale.Error == "" || stale.ViewCallbacks != 0 || stale.ViewStatus != nil {
		t.Fatalf("old leader admitted a view after replacement: %+v", stale)
	}
	harness.setBlocked(leaderIndex, false)
	for _, process := range processes {
		requireAuthorityHCProcessAlive(t, process)
	}
	waitAuthorityHCNetNSSubset(t, processes, 2, 20*time.Second)
	freshReads(waitAuthorityHCLeader(t, processes, 15*time.Second))
}

func waitAuthorityHCNetNSInactive(t *testing.T, process *authorityHCProcess, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
		if err == nil && !response.Status.Active {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	status := mustAuthorityHCStatus(t, process)
	t.Fatalf("isolated old leader remained active: %+v", status.Status)
}

func commitAuthorityHCNetNSTransact(t *testing.T, process *authorityHCProcess, id int, sequence uint64, payload string) {
	t.Helper()
	response := mustAuthorityHCCall(t, process, authorityHCRequest{ID: id, Op: "transact", Domain: "namespace", Payload: payload})
	if response.Error != "" || response.Result == nil || response.Result.Sequence != sequence {
		t.Fatalf("transaction id=%d response=%+v", id, response)
	}
}

func waitAuthorityHCNetNSSubset(t *testing.T, processes map[string]*authorityHCProcess, sequence uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		all := true
		var head string
		var domains map[string]uint64
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil || response.Status.Last != sequence || response.Status.Committed != sequence || response.Status.Applied != sequence {
				all = false
				break
			}
			if head == "" {
				head = response.Status.HeadHash
				domains = maps.Clone(response.Status.DomainApplied)
			} else if head != response.Status.HeadHash {
				all = false
				break
			} else if !maps.Equal(domains, response.Status.DomainApplied) {
				all = false
				break
			}
		}
		if all && head != "" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("netns subset did not converge to sequence %d", sequence)
}

func requireAuthorityHCProcessAlive(t *testing.T, process *authorityHCProcess) {
	t.Helper()
	if process == nil {
		t.Fatal("Authority HashiCorp process is nil")
	}
	select {
	case <-process.done:
		t.Fatalf("Authority HashiCorp process %s exited during network isolation: %v\nstdout:\n%s\nstderr:\n%s", process.spec.NodeID, process.waitErr, process.output(), process.stderr.String())
	default:
	}
}

func authorityHCNetNSIndex(specs []authorityHCProcessSpec, id string) int {
	for i, spec := range specs {
		if spec.NodeID == id {
			return i
		}
	}
	return -1
}

type authorityHCNetNS struct {
	t          *testing.T
	ip         string
	root       string
	bridge     string
	namespaces []string
	interfaces []string
	guardian   *exec.Cmd
	closeOnce  sync.Once
}

func newAuthorityHCNetNS(t *testing.T, count int) *authorityHCNetNS {
	t.Helper()
	ipPath, err := exec.LookPath("ip")
	if err != nil {
		t.Skipf("owned netns test requires iproute2: %v", err)
	}
	// PID-only names can collide with interfaces left by an interrupted prior
	// run or with the next opt-in test before netlink has finished removing a
	// bridge. Keep every kernel object name unique within the short test run.
	token := fmt.Sprintf("%08x", uint32(time.Now().UnixNano())^uint32(os.Getpid()))
	h := &authorityHCNetNS{t: t, ip: ipPath, root: t.TempDir(), bridge: "cfhbr" + token}
	for i := 0; i < count; i++ {
		h.namespaces = append(h.namespaces, fmt.Sprintf("cfhns%s%d", token, i))
		h.interfaces = append(h.interfaces, fmt.Sprintf("cfheth%s%d", token, i))
	}
	t.Cleanup(h.close)
	h.startGuardian()
	h.run("link", "add", "name", h.bridge, "type", "bridge")
	h.run("link", "set", h.bridge, "up")
	for i, namespace := range h.namespaces {
		h.run("netns", "add", namespace)
		host := fmt.Sprintf("cfhv%s%d", token, i)
		peer := fmt.Sprintf("cfhp%s%d", token, i)
		h.run("link", "add", host, "type", "veth", "peer", "name", peer)
		h.run("link", "set", host, "master", h.bridge)
		h.run("link", "set", host, "up")
		h.run("link", "set", peer, "netns", namespace)
		h.run("netns", "exec", namespace, "ip", "link", "set", peer, "name", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", "lo", "up")
		h.run("netns", "exec", namespace, "ip", "addr", "add", h.ipAddress(i)+"/24", "dev", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", h.interfaces[i], "up")
	}
	return h
}

func (h *authorityHCNetNS) path(name string) string { return h.root + "/" + name }

func (h *authorityHCNetNS) ipAddress(index int) string { return fmt.Sprintf("10.231.0.%d", index+1) }

func (h *authorityHCNetNS) address(index int) string {
	return net.JoinHostPort(h.ipAddress(index), "17410")
}

func (h *authorityHCNetNS) run(args ...string) {
	h.t.Helper()
	command := exec.Command(h.ip, args...)
	if output, err := command.CombinedOutput(); err != nil {
		h.t.Fatalf("ip %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
}

func (h *authorityHCNetNS) setBlocked(index int, blocked bool) {
	state := "up"
	if blocked {
		state = "down"
	}
	h.run("netns", "exec", h.namespaces[index], "ip", "link", "set", h.interfaces[index], state)
}

func (h *authorityHCNetNS) startGuardian() {
	h.t.Helper()
	// The guardian is a separate process group. If the test binary is killed
	// before testing.T cleanup runs, it notices the dead parent and removes the
	// owned namespace/bridge names. It receives only generated names as argv;
	// no shell interpolation or host firewall command is involved.
	const script = `parent="$1"; start="$2"; bridge="$3"; shift 3; while [ -r "/proc/$parent/stat" ] && [ "$(awk '{print $22}' "/proc/$parent/stat" 2>/dev/null)" = "$start" ]; do sleep 1; done; for ns in "$@"; do ip netns del "$ns" 2>/dev/null || true; done; ip link del "$bridge" 2>/dev/null || true`
	start, err := currentProcessStartTime()
	if err != nil {
		h.t.Fatalf("read test process start time: %v", err)
	}
	args := []string{"-eu", "-c", script, "compactfs-netns-guardian", strconv.Itoa(os.Getpid()), start, h.bridge}
	args = append(args, h.namespaces...)
	h.guardian = exec.Command("/bin/sh", args...)
	h.guardian.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := h.guardian.Start(); err != nil {
		h.t.Fatalf("start netns cleanup guardian: %v", err)
	}
}

func currentProcessStartTime() (string, error) {
	raw, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return "", err
	}
	closeName := strings.LastIndex(string(raw), ") ")
	if closeName < 0 {
		return "", fmt.Errorf("malformed /proc/self/stat")
	}
	fields := strings.Fields(string(raw)[closeName+2:])
	if len(fields) <= 19 {
		return "", fmt.Errorf("short /proc/self/stat")
	}
	return fields[19], nil
}

func (h *authorityHCNetNS) close() {
	h.closeOnce.Do(func() {
		if h.guardian != nil && h.guardian.Process != nil {
			_ = syscall.Kill(-h.guardian.Process.Pid, syscall.SIGTERM)
			_, _ = h.guardian.Process.Wait()
		}
		for i := len(h.namespaces) - 1; i >= 0; i-- {
			_ = exec.Command(h.ip, "netns", "del", h.namespaces[i]).Run()
		}
		_ = exec.Command(h.ip, "link", "del", h.bridge).Run()
	})
}
