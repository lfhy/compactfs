//go:build linux

package authority

import (
	"fmt"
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
	isolatedStatus := mustAuthorityHCStatus(t, processes[followerID])
	if isolatedStatus.Status.Last >= 2 {
		t.Fatalf("isolated follower %s advanced during partition: %+v", followerID, isolatedStatus.Status)
	}
	harness.setBlocked(followerIndex, false)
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
	harness.setBlocked(leaderIndex, false)
	waitAuthorityHCNetNSSubset(t, processes, 3, 40*time.Second)
	if recovered := mustAuthorityHCStatus(t, processes[leaderID]); recovered.Status.Last != 3 {
		t.Fatalf("isolated old leader did not catch up: %+v", recovered.Status)
	}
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
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil || response.Status.Last != sequence || response.Status.Committed != sequence || response.Status.Applied != sequence {
				all = false
				break
			}
			if head == "" {
				head = response.Status.HeadHash
			} else if head != response.Status.HeadHash {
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
	h := &authorityHCNetNS{t: t, ip: ipPath, root: t.TempDir(), bridge: fmt.Sprintf("cfhbr%05d", os.Getpid()%100000)}
	for i := 0; i < count; i++ {
		h.namespaces = append(h.namespaces, fmt.Sprintf("cfhns%05d%d", os.Getpid()%100000, i))
		h.interfaces = append(h.interfaces, fmt.Sprintf("cfheth%05d%d", os.Getpid()%100000, i))
	}
	t.Cleanup(h.close)
	h.startGuardian()
	h.run("link", "add", "name", h.bridge, "type", "bridge")
	h.run("link", "set", h.bridge, "up")
	for i, namespace := range h.namespaces {
		h.run("netns", "add", namespace)
		host := fmt.Sprintf("cfhv%05d%d", os.Getpid()%100000, i)
		peer := fmt.Sprintf("cfhp%05d%d", os.Getpid()%100000, i)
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
