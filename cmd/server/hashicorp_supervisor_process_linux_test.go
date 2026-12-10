//go:build linux

package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaHashiCorpSupervisorRealProcessRestart proves the production
// supervise-hashicorp command owns and restarts one real HashiCorp Meta child
// on the same identity, without executing the paired-Meta fencing path. It is
// opt-in because it requires an already-built product ELF and writes isolated
// process artifacts below disk2/disk4.
func TestMetaHashiCorpSupervisorRealProcessRestart(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_SUPERVISOR_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_SUPERVISOR_PROCESS=1 for the HashiCorp supervisor process gate")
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
	t.Logf("HashiCorp supervisor product binary sha256=%s", binarySHA)

	workRoot := os.Getenv("CPFS_META_HASHICORP_SUPERVISOR_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-supervisor-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_SUPERVISOR_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained HashiCorp supervisor artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove process artifacts: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	metaAddress := backupFreeAddress(t)
	hashicorpAddress := backupFreeAddress(t)
	gatewayURL := "http://" + backupFreeAddress(t)
	dataAddresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	spec := fmt.Sprintf("meta-1@http://%s@1@100", metaAddress)
	result := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddress, "--meta-raft-members", spec)
	t.Logf("server init: %s", strings.TrimSpace(string(result.stdout)))

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1"})
	metaArgs := []string{
		"-c", emptyConfig,
		"--cluster-config", filepath.Join(credentials, "meta-1.json"),
		"--listen", metaAddress, "--advertise", "http://" + metaAddress,
		"--metadata", filepath.Join(root, "meta-1", "namespace.db"),
		"--cluster-index", filepath.Join(root, "meta-1", "placement.db"),
		"--authority-directory", filepath.Join(root, "meta-1", "authority"),
		"--cache", "", "--writeback=false", "--metadata-backup=false",
		"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
		"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
		"--gw", gatewayURL,
		"--consensus-engine", "hashicorp-raft",
		"--hashicorp-bind", hashicorpAddress, "--hashicorp-advertise", hashicorpAddress,
		"--hashicorp-ca-file", tlsFixture.caFile,
		"--hashicorp-certificate-file", tlsFixture.certFiles[0],
		"--hashicorp-private-key-file", tlsFixture.keyFiles[0],
		"--hashicorp-server-name", "127.0.0.1",
		"--hashicorp-members", "meta-1@" + hashicorpAddress,
		"--hashicorp-peer-certificates", "meta-1=" + tlsFixture.pins["meta-1"],
	}
	supervisorArgs := []string{
		"server", "supervise-hashicorp",
		"--restart-backoff", "20ms", "--restart-backoff-max", "100ms", "--stable-after", "1s", "--",
	}
	supervisorArgs = append(supervisorArgs, metaArgs...)
	supervisor := startMetaRestartProcess(t, root, temp, "meta-supervisor", binary, supervisorArgs)
	processes = append(processes, supervisor)

	for i, address := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		process := startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", address, "--advertise", "http://" + address,
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", "http://" + metaAddress,
		})
		processes = append(processes, process)
	}
	for i, address := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, processes[i+1])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	leader := waitMetaRuntimeLeader(t, ctx, []string{metaAddress}, []*metaRestartProcess{supervisor}, clientHTTP)
	t.Logf("initial HashiCorp leader=%s term=%d activation=%d cut=%d", leader.status.NodeID, leader.status.Term, leader.status.Activation, leader.status.Applied)

	clientIdentity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: "http://" + metaAddress, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID,
			AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey,
		})
		if err != nil {
			t.Fatalf("dial HashiCorp Meta: %v", err)
		}
		return client
	}
	baseline := metaRestartPayload("hashicorp supervisor baseline", 1<<16)
	client := dial()
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatalf("close pre-restart client: %v", err)
	}

	children, err := supervisedChildPIDs(supervisor.cmd.Process.Pid)
	if err != nil || len(children) != 1 {
		t.Fatalf("supervisor children before kill=%v err=%v", children, err)
	}
	oldChild := children[0]
	if err := syscall.Kill(oldChild, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL supervised Meta child %d: %v", oldChild, err)
	}
	newChild := waitSupervisedChildReplacement(t, ctx, supervisor.cmd.Process.Pid, oldChild)
	t.Logf("supervised HashiCorp Meta child restarted old=%d new=%d", oldChild, newChild)
	waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddress, supervisor)

	client = dial()
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	post := metaRestartPayload("hashicorp supervisor post restart", 1<<15)
	writeMetaRestartFile(t, ctx, client, "post-restart.bin", post)
	readMetaRestartFile(t, ctx, client, "post-restart.bin", post)
	if err := client.Close(); err != nil {
		t.Fatalf("close post-restart client: %v", err)
	}
	logBody, err := os.ReadFile(filepath.Join(root, "meta-supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"compactfs HashiCorp Meta supervisor started attempt=1", "compactfs HashiCorp Meta supervisor child exited attempt=1", "compactfs HashiCorp Meta supervisor started attempt=2"} {
		if !bytes.Contains(logBody, []byte(want)) {
			t.Fatalf("supervisor log missing %q:\n%s", want, logBody)
		}
	}
}

func supervisedChildPIDs(pid int) ([]int, error) {
	tasks, err := filepath.Glob(filepath.Join("/proc", strconv.Itoa(pid), "task", "*"))
	if err != nil {
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, fmt.Errorf("process %d has no proc tasks", pid)
	}
	seen := map[int]bool{}
	var children []int
	for _, task := range tasks {
		body, err := os.ReadFile(filepath.Join(task, "children"))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		for _, field := range strings.Fields(string(body)) {
			child, err := strconv.Atoi(field)
			if err != nil || child <= 0 {
				return nil, fmt.Errorf("parse child pid %q: %w", field, err)
			}
			if !seen[child] {
				seen[child] = true
				children = append(children, child)
			}
		}
	}
	return children, nil
}

func waitSupervisedChildReplacement(t *testing.T, ctx context.Context, supervisorPID, oldChild int) int {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last []int
	var lastErr error
	for time.Now().Before(deadline) && ctx.Err() == nil {
		last, lastErr = supervisedChildPIDs(supervisorPID)
		if lastErr == nil {
			for _, child := range last {
				if child != oldChild {
					return child
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("supervisor pid=%d did not replace child=%d: children=%v err=%v ctx=%v", supervisorPID, oldChild, last, lastErr, ctx.Err())
	return 0
}
