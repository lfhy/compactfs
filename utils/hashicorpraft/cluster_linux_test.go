//go:build linux

package hashicorpraft_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils"
	hashicorpraft "github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const (
	helperEnv         = "COMPACTFS_HASHICORPRAFT_HELPER"
	helperDir         = "COMPACTFS_HASHICORPRAFT_DIR"
	helperCluster     = "COMPACTFS_HASHICORPRAFT_CLUSTER"
	helperNode        = "COMPACTFS_HASHICORPRAFT_NODE"
	helperBind        = "COMPACTFS_HASHICORPRAFT_BIND"
	helperMembers     = "COMPACTFS_HASHICORPRAFT_MEMBERS"
	helperTLSCert     = "COMPACTFS_HASHICORPRAFT_TLS_CERT"
	helperTLSKey      = "COMPACTFS_HASHICORPRAFT_TLS_KEY"
	helperTLSCA       = "COMPACTFS_HASHICORPRAFT_TLS_CA"
	helperTLSPeers    = "COMPACTFS_HASHICORPRAFT_TLS_PEERS"
	helperIncarnation = "COMPACTFS_HASHICORPRAFT_INCARNATION"
	helperMembership  = "COMPACTFS_HASHICORPRAFT_MEMBERSHIP"

	hashicorpraftHelperServerName = "COMPACTFS_HASHICORPRAFT_TLS_SERVER_NAME"
	hashicorpraftHelperGroupID    = "COMPACTFS_HASHICORPRAFT_TLS_GROUP_ID"
	hashicorpraftHelperGeneration = "COMPACTFS_HASHICORPRAFT_TLS_GENERATION"
	hashicorpraftHelperEpoch      = "COMPACTFS_HASHICORPRAFT_TLS_EPOCH"
)

func TestHashicorpRaftProcessHelper(t *testing.T) {
	if os.Getenv(helperEnv) != "1" {
		return
	}
	runProcessNode(t)
}

func TestHashicorpRaftThreeProcessFailoverAndCatchup(t *testing.T) {
	root := t.TempDir()
	addrs := []string{reserveTCPAddr(t), reserveTCPAddr(t), reserveTCPAddr(t)}
	ids := []string{"node-1", "node-2", "node-3"}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addrs[i]}
	}
	children := make([]*processNode, 0, len(ids))
	for i := range ids {
		spec := nodeSpec{
			Dir:     filepath.Join(root, ids[i]),
			Cluster: "three-process-cluster",
			ID:      ids[i],
			Bind:    addrs[i],
			Members: members,
		}
		if err := os.Mkdir(spec.Dir, 0o700); err != nil {
			t.Fatal(err)
		}
		children = append(children, startProcessNode(t, spec))
	}

	leader := waitForLeader(t, children, 25*time.Second)
	waitForLeaderContact(t, children, leader.spec.ID, 10*time.Second)
	leader.barrier(t)
	leader.verify(t)
	leader.rejectWrongTerm(t, "wrong-term", "must-not-commit")
	leader.rejectCanceled(t, "canceled", "must-not-commit")

	wantValues := map[string]string{
		"before-1": "one",
		"before-2": "two",
		"before-3": "three",
	}
	for key, value := range wantValues {
		leader.propose(t, key, value)
	}
	waitForStateKeys(t, children, wantValues, 15*time.Second)
	for _, child := range children {
		state, err := readState(child.spec.Dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, rejected := range []string{"wrong-term", "canceled"} {
			if _, exists := state[rejected]; exists {
				t.Fatalf("rejected command %q applied on %s", rejected, child.spec.ID)
			}
		}
	}

	oldStatus := readStatus(t, leader)
	oldTerm := oldStatus.Term
	oldLast := oldStatus.Last
	oldCommit := oldStatus.Commit

	leader.kill(t)
	dbPath := filepath.Join(leader.spec.Dir, "raft.db")
	store, err := raftstore.Open(dbPath)
	if err != nil {
		t.Fatalf("open killed leader store: %v\n%s", err, leader.output())
	}
	durableTerm, err := store.GetUint64([]byte("CurrentTerm"))
	if err != nil {
		_ = store.Close()
		t.Fatalf("durable term: %v", err)
	}
	durableLast, err := store.LastIndex()
	if err != nil {
		_ = store.Close()
		t.Fatalf("durable last: %v", err)
	}
	var durableEntry raft.Log
	if durableLast > 0 {
		err = store.GetLog(durableLast, &durableEntry)
	}
	if closeErr := store.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("read durable log tail: %v", err)
	}
	if durableTerm < oldTerm || durableLast < oldLast || durableEntry.Term == 0 {
		t.Fatalf("durable store regressed: term=%d old=%d last=%d old=%d logTerm=%d",
			durableTerm, oldTerm, durableLast, oldLast, durableEntry.Term)
	}

	survivors := make([]*processNode, 0, 2)
	for _, child := range children {
		if child != leader {
			survivors = append(survivors, child)
		}
	}
	newLeader := waitForLeader(t, survivors, 25*time.Second)
	if readStatus(t, newLeader).Term <= oldTerm {
		t.Fatalf("new leader did not advance past term %d", oldTerm)
	}
	afterProposal := newLeader.propose(t, "after-failover", "committed-by-two")
	for _, child := range survivors {
		waitForStateKey(t, child, "after-failover", "committed-by-two", 15*time.Second)
	}

	restarted := startProcessNode(t, leader.spec)
	all := append(append([]*processNode(nil), survivors...), restarted)
	waitForStateKey(t, restarted, "after-failover", "committed-by-two", 30*time.Second)
	waitForCommitApplied(t, restarted, afterProposal.Index, 20*time.Second)
	finalLeader := waitForLeader(t, all, 25*time.Second)
	waitForLeaderContact(t, all, finalLeader.spec.ID, 20*time.Second)
	restartedStatus := readStatus(t, restarted)
	if restartedStatus.Term < durableTerm ||
		restartedStatus.Last < durableLast ||
		restartedStatus.Commit < afterProposal.Index ||
		restartedStatus.Applied < afterProposal.Index {
		t.Fatalf("restart did not catch up: status=%+v durable term=%d last=%d proposal=%d",
			restartedStatus, durableTerm, durableLast, afterProposal.Index)
	}
	if restartedStatus.Commit < oldCommit {
		t.Fatalf("restart commit %d below old leader commit %d", restartedStatus.Commit, oldCommit)
	}
}

func TestHashicorpRaftLeaderSIGKILLSnapshotRecovery(t *testing.T) {
	root := t.TempDir()
	addr := reserveTCPAddr(t)
	spec := nodeSpec{
		Dir:     filepath.Join(root, "single"),
		Cluster: "single-process-cluster",
		ID:      "node-1",
		Bind:    addr,
		Members: []hashicorpraft.Member{{ID: "node-1", Address: addr}},
	}
	if err := os.Mkdir(spec.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	child := startProcessNode(t, spec)
	leader := waitForLeader(t, []*processNode{child}, 20*time.Second)
	if leader != child {
		t.Fatalf("unexpected leader")
	}
	child.propose(t, "snap-1", "alpha")
	child.propose(t, "snap-2", "beta")
	largeValue := strings.Repeat("x", 16<<10)
	child.propose(t, "snap-large", largeValue)
	child.snapshot(t)
	before := readStatus(t, child)

	snapshotCount := 0
	entries, err := os.ReadDir(filepath.Join(spec.Dir, "snapshots", "snapshots"))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() && !strings.HasSuffix(entry.Name(), ".tmp") {
			snapshotCount++
		}
	}
	if snapshotCount == 0 {
		t.Fatal("snapshot operation succeeded without a durable snapshot directory")
	}

	child.kill(t)
	store, err := raftstore.Open(filepath.Join(spec.Dir, "raft.db"))
	if err != nil {
		t.Fatalf("open killed store: %v\n%s", err, child.output())
	}
	durableTerm, termErr := store.GetUint64([]byte("CurrentTerm"))
	durableLast, lastErr := store.LastIndex()
	var appliedEntry raft.Log
	appliedErr := store.GetLog(before.Applied, &appliedEntry)
	_ = store.Close()
	if err := errors.Join(termErr, lastErr, appliedErr); err != nil {
		t.Fatalf("read durable store: %v", err)
	}
	if durableTerm < before.Term || durableLast < before.Last || appliedEntry.Index != before.Applied {
		t.Fatalf("durable term/last/applied mismatch: term=%d before=%d last=%d before=%d applied=%d before=%d",
			durableTerm, before.Term, durableLast, before.Last, appliedEntry.Index, before.Applied)
	}

	// Force the restart to consume the durable snapshot instead of a local
	// convenience copy of the application state.
	statePath := filepath.Join(spec.Dir, "state.json")
	if err := os.Remove(statePath); err != nil {
		t.Fatalf("remove state before restart: %v", err)
	}
	_ = os.Remove(filepath.Join(spec.Dir, "restore-events.log"))
	restarted := startProcessNode(t, spec)
	waitForStateKey(t, restarted, "snap-1", "alpha", 20*time.Second)
	waitForStateKey(t, restarted, "snap-2", "beta", 20*time.Second)
	waitForStateKey(t, restarted, "snap-large", largeValue, 20*time.Second)
	waitForSnapshotRestore(t, spec.Dir, before.Applied, appliedEntry.Term, 20*time.Second)
	waitForLeader(t, []*processNode{restarted}, 20*time.Second)
	waitForCommitApplied(t, restarted, before.Commit, 20*time.Second)
	after := readStatus(t, restarted)
	if after.Term < durableTerm || after.Last < durableLast ||
		after.Commit < before.Commit || after.Applied < before.Applied {
		t.Fatalf("restart after SIGKILL did not recover durable frontier: before=%+v after=%+v durableTerm=%d durableLast=%d",
			before, after, durableTerm, durableLast)
	}
	restarted.quit(t)
}

type nodeSpec struct {
	Dir         string
	Cluster     string
	ID          string
	Bind        string
	Incarnation string
	Members     []hashicorpraft.Member
	// Membership optionally points the child at a canonical v1/v2 plan file.
	// The rotation test rewrites this file between child commands.
	Membership string
	TLS        *tlsProcessSpec
}

// tlsProcessSpec points a helper child at PEM material generated by the
// parent test. The child never generates or trusts keys implicitly.
type tlsProcessSpec struct {
	CertFile   string
	KeyFile    string
	CAFile     string
	Peers      map[string]string
	ServerName string
	GroupID    string
	Generation uint64
	Epoch      uint64
}

type processNode struct {
	t      *testing.T
	spec   nodeSpec
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan string
	stderr lockedBuffer

	done     chan struct{}
	waitErr  error
	killOnce sync.Once
}

func startProcessNode(t *testing.T, spec nodeSpec) *processNode {
	t.Helper()
	for _, name := range []string{"ready", "status.json"} {
		_ = os.Remove(filepath.Join(spec.Dir, name))
	}
	members, err := json.Marshal(spec.Members)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestHashicorpRaftProcessHelper$", "-test.timeout=90s")
	cmd.Env = append(os.Environ(),
		helperEnv+"=1",
		helperDir+"="+spec.Dir,
		helperCluster+"="+spec.Cluster,
		helperNode+"="+spec.ID,
		helperBind+"="+spec.Bind,
		helperMembers+"="+string(members),
		"GOMAXPROCS=1",
	)
	if spec.Incarnation != "" {
		cmd.Env = append(cmd.Env, helperIncarnation+"="+spec.Incarnation)
	}
	if spec.Membership != "" {
		cmd.Env = append(cmd.Env, helperMembership+"="+spec.Membership)
	}
	if spec.TLS != nil {
		peers, err := json.Marshal(spec.TLS.Peers)
		if err != nil {
			t.Fatal(err)
		}
		cmd.Env = append(cmd.Env,
			helperTLSCert+"="+spec.TLS.CertFile,
			helperTLSKey+"="+spec.TLS.KeyFile,
			helperTLSCA+"="+spec.TLS.CAFile,
			helperTLSPeers+"="+string(peers),
			hashicorpraftHelperServerName+"="+spec.TLS.ServerName,
			hashicorpraftHelperGroupID+"="+spec.TLS.GroupID,
			hashicorpraftHelperGeneration+"="+strconv.FormatUint(spec.TLS.Generation, 10),
			hashicorpraftHelperEpoch+"="+strconv.FormatUint(spec.TLS.Epoch, 10),
		)
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = &lockedBuffer{}
	child := &processNode{
		t: t, spec: spec, cmd: cmd, lines: make(chan string, 32), done: make(chan struct{}),
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	child.stdin = stdin
	if err := cmd.Start(); err != nil {
		t.Fatalf("start process node %s: %v", spec.ID, err)
	}
	t.Cleanup(child.stop)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			child.lines <- scanner.Text()
		}
		close(child.lines)
	}()
	go func() {
		child.waitErr = cmd.Wait()
		close(child.done)
	}()
	readyPath := filepath.Join(spec.Dir, "ready")
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-child.done:
			t.Fatalf("node %s exited before ready: %v\n%s", spec.ID, child.waitErr, child.output())
		case <-ticker.C:
			if raw, err := os.ReadFile(readyPath); err == nil && string(raw) == "ready\n" {
				return child
			}
		case <-deadline.C:
			child.stop()
			t.Fatalf("node %s readiness timeout\n%s", spec.ID, child.output())
		}
	}
}

func (n *processNode) status() (hashicorpraft.Status, bool) {
	path := filepath.Join(n.spec.Dir, "status.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return hashicorpraft.Status{}, false
	}
	var status hashicorpraft.Status
	if err := json.Unmarshal(raw, &status); err != nil {
		return hashicorpraft.Status{}, false
	}
	return status, true
}

func (n *processNode) propose(t *testing.T, key, value string) hashicorpraft.Proposal {
	t.Helper()
	status, ok := n.status()
	if !ok || status.State != "Leader" {
		t.Fatalf("node %s is not leader: %+v ok=%v", n.spec.ID, status, ok)
	}
	command, _ := json.Marshal(map[string]string{"key": key, "value": value})
	reply := n.request(t, "propose-term "+strconv.FormatUint(status.Term, 10)+" "+string(command))
	if !reply.OK {
		t.Fatalf("proposal on %s failed: %s\n%s", n.spec.ID, reply.Error, n.output())
	}
	return hashicorpraft.Proposal{Index: reply.Index, Term: reply.Term}
}

func (n *processNode) snapshot(t *testing.T) {
	t.Helper()
	reply := n.request(t, "snapshot")
	if !reply.OK {
		t.Fatalf("snapshot on %s failed: %s\n%s", n.spec.ID, reply.Error, n.output())
	}
}

func (n *processNode) barrier(t *testing.T) {
	t.Helper()
	reply := n.request(t, "barrier")
	if !reply.OK {
		t.Fatalf("read barrier on %s failed: %s\n%s", n.spec.ID, reply.Error, n.output())
	}
}

func (n *processNode) verify(t *testing.T) {
	t.Helper()
	reply := n.request(t, "verify")
	if !reply.OK {
		t.Fatalf("leader verification on %s failed: %s\n%s", n.spec.ID, reply.Error, n.output())
	}
}

func (n *processNode) rejectWrongTerm(t *testing.T, key, value string) {
	t.Helper()
	status, ok := n.status()
	if !ok || status.State != "Leader" {
		t.Fatalf("node %s is not leader: %+v ok=%v", n.spec.ID, status, ok)
	}
	command, _ := json.Marshal(map[string]string{"key": key, "value": value})
	reply := n.request(t, "propose-term "+strconv.FormatUint(status.Term+100, 10)+" "+string(command))
	if reply.OK || !strings.Contains(reply.Error, "leadership term changed") {
		t.Fatalf("wrong-term proposal was not rejected distinctly: %+v", reply)
	}
}

func (n *processNode) rejectCanceled(t *testing.T, key, value string) {
	t.Helper()
	command, _ := json.Marshal(map[string]string{"key": key, "value": value})
	reply := n.request(t, "propose-canceled "+string(command))
	if reply.OK || !strings.Contains(reply.Error, "context canceled") {
		t.Fatalf("canceled proposal was not rejected distinctly: %+v", reply)
	}
}

func (n *processNode) request(t *testing.T, command string) helperReply {
	t.Helper()
	if _, err := io.WriteString(n.stdin, command+"\n"); err != nil {
		t.Fatalf("write %s to %s: %v\n%s", command, n.spec.ID, err, n.output())
	}
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case line, ok := <-n.lines:
		if !ok {
			t.Fatalf("node %s closed stdout before reply\n%s", n.spec.ID, n.output())
		}
		var reply helperReply
		if err := json.Unmarshal([]byte(line), &reply); err != nil {
			t.Fatalf("decode reply from %s %q: %v", n.spec.ID, line, err)
		}
		return reply
	case <-n.done:
		t.Fatalf("node %s exited during %q: %v\n%s", n.spec.ID, command, n.waitErr, n.output())
	case <-timer.C:
		t.Fatalf("node %s reply timeout for %q\n%s", n.spec.ID, command, n.output())
	}
	return helperReply{}
}

func (n *processNode) quit(t *testing.T) {
	t.Helper()
	reply := n.request(t, "quit")
	if !reply.OK {
		t.Fatalf("graceful shutdown on %s failed: %s", n.spec.ID, reply.Error)
	}
	select {
	case <-n.done:
		if n.waitErr != nil {
			t.Fatalf("node %s exited after graceful shutdown: %v\n%s", n.spec.ID, n.waitErr, n.output())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("node %s did not exit after graceful shutdown\n%s", n.spec.ID, n.output())
	}
}

func (n *processNode) kill(t *testing.T) {
	t.Helper()
	n.killOnce.Do(func() {
		if n.cmd.Process != nil {
			_ = syscall.Kill(-n.cmd.Process.Pid, syscall.SIGKILL)
		}
	})
	select {
	case <-n.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("node %s did not exit after SIGKILL", n.spec.ID)
	}
}

func (n *processNode) stop() {
	n.killOnce.Do(func() {
		if n.cmd.Process != nil {
			_ = syscall.Kill(-n.cmd.Process.Pid, syscall.SIGKILL)
		}
	})
	select {
	case <-n.done:
	case <-time.After(5 * time.Second):
	}
	_ = n.stdin.Close()
}

func (n *processNode) output() string { return n.stderr.String() }

func waitForLeader(t *testing.T, nodes []*processNode, timeout time.Duration) *processNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var candidate *processNode
	stable := 0
	for time.Now().Before(deadline) {
		var leader *processNode
		for _, node := range nodes {
			status, ok := node.status()
			if ok && status.State == "Leader" {
				if leader != nil {
					leader = nil
					break
				}
				leader = node
			}
		}
		if leader != nil {
			if leader == candidate {
				stable++
			} else {
				candidate = leader
				stable = 1
			}
			if stable >= 3 {
				return leader
			}
		} else {
			candidate = nil
			stable = 0
		}
		time.Sleep(25 * time.Millisecond)
	}
	var details strings.Builder
	for _, node := range nodes {
		status, _ := node.status()
		fmt.Fprintf(&details, "\n%s status=%+v\n", node.spec.ID, status)
	}
	t.Fatalf("leader election timeout%s", details.String())
	return nil
}

func waitForLeaderContact(t *testing.T, nodes []*processNode, leaderID string, timeout time.Duration) {
	t.Helper()
	waitFor(t, "leader contact", timeout, func() bool {
		for _, node := range nodes {
			status, ok := node.status()
			if !ok || status.LeaderID != leaderID {
				return false
			}
		}
		return true
	}, func() string {
		var details strings.Builder
		for _, node := range nodes {
			status, _ := node.status()
			fmt.Fprintf(&details, "\n%s status=%+v\n%s", node.spec.ID, status, node.output())
		}
		return details.String()
	})
}

func waitForStateKeys(t *testing.T, nodes []*processNode, values map[string]string, timeout time.Duration) {
	t.Helper()
	for key, value := range values {
		for _, node := range nodes {
			waitForStateKey(t, node, key, value, timeout)
		}
	}
}

func waitForStateKey(t *testing.T, node *processNode, key, value string, timeout time.Duration) {
	t.Helper()
	waitFor(t, "state "+key+" on "+node.spec.ID, timeout, func() bool {
		state, err := readState(node.spec.Dir)
		return err == nil && state[key] == value
	}, node.output)
}

func waitForCommitApplied(t *testing.T, node *processNode, index uint64, timeout time.Duration) {
	t.Helper()
	waitFor(t, "commit/apply index", timeout, func() bool {
		status, ok := node.status()
		return ok && status.Commit >= index && status.Applied >= index
	}, func() string {
		status, _ := node.status()
		return fmt.Sprintf("status=%+v\n%s", status, node.output())
	})
}

func waitForSnapshotRestore(t *testing.T, dir string, index, term uint64, timeout time.Duration) {
	t.Helper()
	path := filepath.Join(dir, "restore-events.log")
	waitFor(t, "snapshot restore metadata", timeout, func() bool {
		raw, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		scanner := bufio.NewScanner(bytes.NewReader(raw))
		for scanner.Scan() {
			var meta hashicorpraft.SnapshotMeta
			if json.Unmarshal(scanner.Bytes(), &meta) == nil &&
				meta.AppliedIndex == index && meta.AppliedTerm == term {
				return true
			}
		}
		return false
	}, func() string {
		raw, _ := os.ReadFile(path)
		return string(raw)
	})
}

func waitFor(t *testing.T, what string, timeout time.Duration, condition func() bool, detail func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("%s timeout\n%s", what, detail())
}

func readStatus(t *testing.T, node *processNode) hashicorpraft.Status {
	t.Helper()
	status, ok := node.status()
	if !ok {
		t.Fatalf("node %s has no readable status\n%s", node.spec.ID, node.output())
	}
	return status
}

func readState(dir string) (map[string]string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	state := make(map[string]string)
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, err
	}
	return state, nil
}

func reserveTCPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

type helperReply struct {
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
	Index uint64 `json:"index,omitempty"`
	Term  uint64 `json:"term,omitempty"`
}

type helperState struct {
	mu          sync.Mutex
	values      map[string]string
	statePath   string
	restorePath string
}

func loadHelperState(dir string) (*helperState, error) {
	state := &helperState{
		values:      make(map[string]string),
		statePath:   filepath.Join(dir, "state.json"),
		restorePath: filepath.Join(dir, "restore-events.log"),
	}
	raw, err := os.ReadFile(state.statePath)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, &state.values); err != nil {
			return nil, err
		}
		if state.values == nil {
			state.values = make(map[string]string)
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	return state, nil
}

func (s *helperState) Apply(ctx context.Context, log *raft.Log) any {
	if err := ctx.Err(); err != nil {
		return err
	}
	var command struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := json.Unmarshal(log.Data, &command); err != nil {
		return fmt.Errorf("decode command: %w", err)
	}
	if command.Key == "" {
		return errors.New("empty command key")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	next := cloneState(s.values)
	next[command.Key] = command.Value
	if err := writeStateFile(s.statePath, next); err != nil {
		return err
	}
	s.values = next
	return command.Value
}

func (s *helperState) Capture(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(s.values)
}

func (s *helperState) Restore(ctx context.Context, meta hashicorpraft.SnapshotMeta, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	next := make(map[string]string)
	if err := json.Unmarshal(payload, &next); err != nil {
		return fmt.Errorf("decode restored state: %w", err)
	}
	event, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(s.restorePath, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(append(event, '\n')); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := writeStateFile(s.statePath, next); err != nil {
		return err
	}
	s.values = next
	return nil
}

func cloneState(in map[string]string) map[string]string {
	out := make(map[string]string, len(in)+1)
	for key, value := range in {
		out[key] = value
	}
	return out
}

func writeStateFile(path string, values map[string]string) error {
	raw, err := json.Marshal(values)
	if err != nil {
		return err
	}
	return atomicWrite(path, raw, true)
}

func atomicWrite(path string, raw []byte, syncDirectory bool) error {
	dir := filepath.Dir(path)
	file, err := os.CreateTemp(dir, ".tmp-")
	if err != nil {
		return err
	}
	temp := file.Name()
	defer func() { _ = os.Remove(temp) }()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	if syncDirectory {
		return utils.SyncDir(dir)
	}
	return nil
}

func runProcessNode(t *testing.T) {
	dir := os.Getenv(helperDir)
	cluster := os.Getenv(helperCluster)
	nodeID := os.Getenv(helperNode)
	bind := os.Getenv(helperBind)
	if dir == "" || cluster == "" || nodeID == "" || bind == "" {
		t.Fatal("missing process node environment")
	}
	var members []hashicorpraft.Member
	if err := json.Unmarshal([]byte(os.Getenv(helperMembers)), &members); err != nil {
		t.Fatal(err)
	}
	state, err := loadHelperState(dir)
	if err != nil {
		t.Fatal(err)
	}
	groupID := "hashicorpraft-process-test-group"
	generation := uint64(1)
	epoch := uint64(7)
	incarnation := os.Getenv(helperIncarnation)
	if incarnation == "" {
		incarnation = "incarnation-1"
	}
	var secure *hashicorpraft.SecureTransport
	if os.Getenv(helperTLSCert) != "" {
		groupID = os.Getenv(hashicorpraftHelperGroupID)
		if parsed, err := strconv.ParseUint(os.Getenv(hashicorpraftHelperGeneration), 10, 64); err == nil {
			generation = parsed
		}
		if parsed, err := strconv.ParseUint(os.Getenv(hashicorpraftHelperEpoch), 10, 64); err == nil {
			epoch = parsed
		}
		secure, err = loadTLSProcessSpec(
			os.Getenv(helperTLSCert),
			os.Getenv(helperTLSKey),
			os.Getenv(helperTLSCA),
			os.Getenv(helperTLSPeers),
			os.Getenv(hashicorpraftHelperServerName),
		)
		if err != nil {
			t.Fatal(err)
		}
	}
	var membership *hashicorpraft.MembershipPlan
	if path := os.Getenv(helperMembership); path != "" {
		plan, err := hashicorpraft.LoadMembershipPlanFile(path)
		if err != nil {
			t.Fatal(err)
		}
		membership = plan
	}
	node, err := hashicorpraft.Open(hashicorpraft.Options{
		Dir:               dir,
		ClusterID:         cluster,
		NodeID:            nodeID,
		PeerNodeID:        "raft:" + cluster,
		Incarnation:       incarnation,
		Epoch:             epoch,
		GroupID:           groupID,
		Generation:        generation,
		Bind:              bind,
		Advertise:         bind,
		Members:           members,
		Membership:        membership,
		SecureTransport:   secure,
		Timeout:           10 * time.Second,
		HeartbeatTimeout:  150 * time.Millisecond,
		ElectionTimeout:   150 * time.Millisecond,
		CommitTimeout:     20 * time.Millisecond,
		LeaderLease:       100 * time.Millisecond,
		MaxSnapshotBytes:  8 << 20,
		SnapshotThreshold: 1 << 20,
		SnapshotInterval:  time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = node.Shutdown(ctx)
	}()
	if err := node.Start(context.Background(), hashicorpraft.Hooks{
		Apply:   state.Apply,
		Capture: state.Capture,
		Restore: state.Restore,
	}); err != nil {
		t.Fatal(err)
	}
	statusPath := filepath.Join(dir, "status.json")
	writeStatus := func() {
		raw, err := json.Marshal(node.Status())
		if err != nil {
			return
		}
		_ = atomicWrite(statusPath, raw, false)
	}
	writeStatus()
	if err := writeMarker(filepath.Join(dir, "ready"), []byte("ready\n")); err != nil {
		t.Fatal(err)
	}
	stopStatus := make(chan struct{})
	statusDone := make(chan struct{})
	go func() {
		defer close(statusDone)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				writeStatus()
			case <-stopStatus:
				return
			}
		}
	}()
	defer func() {
		close(stopStatus)
		<-statusDone
		writeStatus()
	}()

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Text()
		reply := handleHelperCommand(node, line)
		writeStatus()
		if err := json.NewEncoder(os.Stdout).Encode(reply); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(line, "quit") {
			return
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}

func handleHelperCommand(node *hashicorpraft.Node, line string) helperReply {
	reply := helperReply{}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	switch {
	case line == "snapshot":
		err := node.Snapshot(ctx)
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case line == "barrier":
		err := node.ReadBarrier(ctx)
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case line == "verify":
		err := node.VerifyLeader(ctx)
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case strings.HasPrefix(line, "propose-term "):
		rest := strings.TrimPrefix(line, "propose-term ")
		fields := strings.SplitN(rest, " ", 2)
		if len(fields) != 2 {
			reply.Error = "invalid propose-term command"
			break
		}
		expected, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			reply.Error = err.Error()
			break
		}
		proposal, err := node.ProposeInTerm(ctx, expected, []byte(fields[1]))
		reply.Index = proposal.Index
		reply.Term = proposal.Term
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case strings.HasPrefix(line, "propose-canceled "):
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		proposal, err := node.Propose(ctx, []byte(strings.TrimPrefix(line, "propose-canceled ")))
		reply.Index = proposal.Index
		reply.Term = proposal.Term
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case strings.HasPrefix(line, "install-plan "):
		path := strings.TrimSpace(strings.TrimPrefix(line, "install-plan "))
		plan, err := hashicorpraft.LoadMembershipPlanFile(path)
		if err == nil && plan == nil {
			err = errors.New("membership plan file is missing")
		}
		if err == nil {
			err = node.InstallMembershipPlan(ctx, *plan)
		}
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case strings.HasPrefix(line, "install-cert "):
		fields := strings.SplitN(strings.TrimSpace(strings.TrimPrefix(line, "install-cert ")), " ", 3)
		if len(fields) != 3 {
			reply.Error = "invalid install-cert command"
			break
		}
		cert, err := tls.LoadX509KeyPair(fields[0], fields[1])
		if err == nil {
			var plan *hashicorpraft.MembershipPlan
			plan, err = hashicorpraft.LoadMembershipPlanFile(fields[2])
			if err == nil && plan == nil {
				err = errors.New("membership plan file is missing")
			}
			if err == nil {
				err = node.InstallLocalCertificate(ctx, cert, *plan)
			}
		}
		reply.OK = err == nil
		if err != nil {
			reply.Error = err.Error()
		}
	case line == "quit":
		reply.OK = true
	default:
		reply.Error = "unknown command"
	}
	return reply
}

func writeMarker(path string, raw []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
