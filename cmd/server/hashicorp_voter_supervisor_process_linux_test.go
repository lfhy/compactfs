//go:build linux

package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaHashiCorpThreeVoterSupervisorRealProcess runs a real three-voter
// HashiCorp Meta cluster with every voter owned by a production
// supervise-hashicorp process. It SIGKILLs the current leader's owned child,
// waits for a survivor to be elected while the backoff holds the old member
// down, requires the same identity to restart under the same supervisor as a
// caught-up follower, then reads the pre-failure bytes and commits a new file.
// It finally stops every supervisor and proves the HTTP and Raft ports are
// released. Same-host loopback only; it is not a cross-host, power-loss or
// external service-manager qualification.
func TestMetaHashiCorpThreeVoterSupervisorRealProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_VOTER_SUPERVISOR_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_VOTER_SUPERVISOR_PROCESS=1 for the three-voter HashiCorp supervisor process gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	binarySHA, err := metaRestartFileSHA256(binary)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("three-voter HashiCorp supervisor product binary sha256=%s", binarySHA)

	workRoot := os.Getenv("CPFS_META_HASHICORP_VOTER_SUPERVISOR_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-voter-supervisor-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_VOTER_SUPERVISOR_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained three-voter HashiCorp supervisor artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove process artifacts: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	metaAddresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	hashicorpAddresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	dataAddresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	gatewayURL := "http://" + backupFreeAddress(t)
	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	ids := []string{"meta-1", "meta-2", "meta-3"}
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), ids)
	hashicorpMembers := make([]string, 0, len(hashicorpAddresses))
	hashicorpPins := make([]string, 0, len(hashicorpAddresses))
	for i, address := range hashicorpAddresses {
		hashicorpMembers = append(hashicorpMembers, fmt.Sprintf("%s@%s", ids[i], address))
		hashicorpPins = append(hashicorpPins, ids[i]+"="+tlsFixture.pins[ids[i]])
	}

	// The five-second restart delay is an explicit operator policy for this
	// drill: it guarantees the two-survivor quorum elects before the killed
	// member's replacement can campaign again. The supervisor itself still owns
	// the restart; this test never starts or adopts a child directly.
	supervisorPrefix := []string{
		"server", "supervise-hashicorp",
		"--restart-backoff", "5s", "--restart-backoff-max", "5s", "--stable-after", "1s", "--",
	}
	var supervisors, dataProcesses []*metaRestartProcess
	for i := range metaAddresses {
		name := ids[i]
		state := filepath.Join(root, name)
		metaArgs := []string{
			"-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaAddresses[i], "--advertise", "http://" + metaAddresses[i],
			"--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false",
			"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
			"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL,
			"--consensus-engine", "hashicorp-raft",
			"--hashicorp-bind", hashicorpAddresses[i], "--hashicorp-advertise", hashicorpAddresses[i],
			"--hashicorp-ca-file", tlsFixture.caFile,
			"--hashicorp-certificate-file", tlsFixture.certFiles[i],
			"--hashicorp-private-key-file", tlsFixture.keyFiles[i],
			"--hashicorp-server-name", "127.0.0.1",
			"--hashicorp-members", strings.Join(hashicorpMembers, ","),
			"--hashicorp-peer-certificates", strings.Join(hashicorpPins, ","),
		}
		args := append(append([]string(nil), supervisorPrefix...), metaArgs...)
		process := startMetaRestartProcess(t, root, temp, name+"-supervisor", binary, args)
		supervisors = append(supervisors, process)
		processes = append(processes, process)
	}
	for i, address := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		process := startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", address, "--advertise", "http://" + address,
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", "http://" + metaAddresses[0],
		})
		dataProcesses = append(dataProcesses, process)
		processes = append(processes, process)
	}
	for i, address := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, dataProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, supervisors, clientHTTP)
	t.Logf("initial supervised HashiCorp leader=%s term=%d activation=%d applied=%d",
		leader.status.NodeID, leader.status.Term, leader.status.Activation, leader.status.Applied)

	children := make([][]int, len(supervisors))
	for i := range supervisors {
		children[i], err = supervisedChildPIDs(supervisors[i].cmd.Process.Pid)
		if err != nil || len(children[i]) != 1 {
			t.Fatalf("supervisor %s children=%v err=%v, want exactly one owned child",
				ids[i], children[i], err)
		}
		t.Logf("supervisor %s pid=%d owns child=%d", ids[i], supervisors[i].cmd.Process.Pid, children[i][0])
	}

	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *clusterfs.Client {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last error
		for time.Now().Before(deadline) && ctx.Err() == nil {
			for _, address := range metaAddresses {
				dialCtx, stop := context.WithTimeout(ctx, 2*time.Second)
				client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
					Server: "http://" + address, DataRoute: "direct", HTTPClient: clientHTTP,
					ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
					AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
				})
				stop()
				if err == nil {
					return client
				}
				last = err
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("dial supervised HashiCorp cluster: %v", last)
		return nil
	}
	client := dial()
	baseline := metaRestartPayload("three-voter supervisor baseline", 1<<15)
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatalf("close pre-failure client: %v", err)
	}

	oldLeader := leader.index
	oldChild := children[oldLeader][0]
	if err := syscall.Kill(oldChild, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL leader %s owned child %d: %v", ids[oldLeader], oldChild, err)
	}
	t.Logf("SIGKILLed leader %s supervised child=%d; waiting for survivor election", ids[oldLeader], oldChild)
	replacement := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, supervisors, clientHTTP, oldLeader)
	if replacement.index == oldLeader {
		t.Fatalf("old leader %s remained selected after child SIGKILL: %+v", ids[oldLeader], replacement.status)
	}
	newChild := waitSupervisedChildReplacement(t, ctx, supervisors[oldLeader].cmd.Process.Pid, oldChild)
	replacementChildren, err := supervisedChildPIDs(supervisors[oldLeader].cmd.Process.Pid)
	if err != nil || len(replacementChildren) != 1 || replacementChildren[0] != newChild {
		t.Fatalf("supervisor %s children after restart=%v err=%v, want exactly replacement child %d",
			ids[oldLeader], replacementChildren, err, newChild)
	}
	t.Logf("survivor %s elected term=%d; supervisor %s restarted same identity old=%d new=%d",
		ids[replacement.index], replacement.status.Term, ids[oldLeader], oldChild, newChild)

	rejoined := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[oldLeader],
		supervisors[oldLeader], replacement.status, clientHTTP)
	if rejoined.NodeID != ids[oldLeader] || rejoined.Role != clustermeta.Follower {
		t.Fatalf("restarted member identity/role = node=%q role=%q, want %s follower",
			rejoined.NodeID, rejoined.Role, ids[oldLeader])
	}
	if rejoined.Term < replacement.status.Term {
		t.Fatalf("restarted follower term=%d behind replacement leader term=%d",
			rejoined.Term, replacement.status.Term)
	}
	t.Logf("restarted child %d rejoined as node=%s role=%s term=%d applied=%d leader=%s",
		newChild, rejoined.NodeID, rejoined.Role, rejoined.Term, rejoined.Applied, rejoined.LeaderID)

	client = dial()
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	afterKill := metaRestartPayload("three-voter supervisor after leader child kill", 1<<15)
	writeMetaRestartFile(t, ctx, client, "after-supervisor-kill.bin", afterKill)
	readMetaRestartFile(t, ctx, client, "after-supervisor-kill.bin", afterKill)
	if err := client.Close(); err != nil {
		t.Fatalf("close post-failover client: %v", err)
	}
	afterWrite, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[replacement.index], clientHTTP)
	if err != nil {
		t.Fatalf("read replacement leader status after write: %v", err)
	}
	waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[oldLeader],
		supervisors[oldLeader], afterWrite, clientHTTP)

	logBody, err := os.ReadFile(filepath.Join(root, ids[oldLeader]+"-supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"compactfs HashiCorp Meta supervisor started attempt=1 child_pid=" + fmt.Sprint(oldChild),
		"compactfs HashiCorp Meta supervisor child exited attempt=1",
		"compactfs HashiCorp Meta supervisor started attempt=2 child_pid=" + fmt.Sprint(newChild),
	} {
		if !bytes.Contains(logBody, []byte(want)) {
			t.Fatalf("supervisor %s log missing %q:\n%s", ids[oldLeader], want, logBody)
		}
	}
	if bytes.Contains(logBody, []byte("compactfs HashiCorp Meta supervisor started attempt=3")) {
		t.Fatalf("supervisor %s restarted the child more than once:\n%s", ids[oldLeader], logBody)
	}

	// Stopping the data first keeps the shutdown free of avoidable RPC noise.
	// SIGTERM to each supervisor must stop its owned child and exit cleanly.
	for i := range dataProcesses {
		dataProcesses[i].terminate(t)
	}
	for i := range dataAddresses {
		waitMetaRestartPortFree(t, dataAddresses[i], 10*time.Second)
	}
	for i := range supervisors {
		supervisors[i].terminate(t)
	}
	for i := range supervisors {
		if exited, exitErr := supervisors[i].exitState(); !exited || exitErr != nil {
			t.Fatalf("supervisor %s did not exit cleanly: exited=%t err=%v", ids[i], exited, exitErr)
		}
		if remaining, err := supervisedChildPIDs(supervisors[i].cmd.Process.Pid); err == nil && len(remaining) != 0 {
			t.Fatalf("supervisor %s exited but retained children %v", ids[i], remaining)
		}
		waitMetaRestartPortFree(t, metaAddresses[i], 10*time.Second)
		waitMetaRestartPortFree(t, hashicorpAddresses[i], 10*time.Second)
	}
	t.Logf("all three supervisors and their owned children stopped; HTTP and HashiCorp ports released")
}
