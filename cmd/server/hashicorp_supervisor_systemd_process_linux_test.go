//go:build linux

package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaHashiCorpSupervisorSystemdRestartRealProcess places the production
// supervise-hashicorp command in a real transient systemd service with
// Restart=on-failure. SIGKILL of the supervisor (not its child) must be
// recovered by systemd as a new unit invocation, and the new supervisor must
// start a new owned Meta child that serves the pre-kill bytes and accepts a
// new write. This is same-host service-manager evidence only; it is not
// Kubernetes/operator, cross-host or physical power-loss qualification.
func TestMetaHashiCorpSupervisorSystemdRestartRealProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_SYSTEMD_RESTART_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_SYSTEMD_RESTART_PROCESS=1 for the systemd supervisor restart gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("systemd transient service gate requires root")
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
	t.Logf("systemd-restart supervisor product binary sha256=%s", binarySHA)

	workRoot := os.Getenv("CPFS_META_HASHICORP_SYSTEMD_RESTART_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-systemd-restart-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_SYSTEMD_RESTART_KEEP") == "1"
	var processes []*metaRestartProcess
	var dataProcesses []*metaRestartProcess
	var unit string
	t.Cleanup(func() {
		if unit != "" {
			_, _ = runSystemctl("stop", unit)
			_ = waitSystemdUnitInactive(unit, 15*time.Second)
			_, _ = runSystemctl("reset-failed", unit)
		}
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained systemd supervisor restart artifacts: %s", root)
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
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddress, "--meta-raft-members", spec)
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1"})
	metaArgs := []string{
		"server", "supervise-hashicorp", "--", "-c", emptyConfig,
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
	supervisor, external := startSystemdSupervisorProcess(t, root, temp, "meta-systemd-supervisor", binary, metaArgs,
		[]string{"Restart=on-failure", "RestartSec=500ms"})
	unit = external.unit
	processes = append(processes, supervisor)
	oldMainPID := external.cmd.Process.Pid
	oldInvocation, _ := systemdUnitProperty(unit, "InvocationID")
	t.Logf("systemd unit=%s initial supervisor pid=%d invocation=%s properties=%s",
		unit, oldMainPID, oldInvocation, strings.TrimSpace(mustSystemdShow(t, unit, "Restart", "RestartUSec", "NRestarts", "ActiveState")))

	for i, address := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		process := startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", address, "--advertise", "http://" + address,
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", "http://" + metaAddress,
		})
		dataProcesses = append(dataProcesses, process)
		processes = append(processes, process)
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, process)
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddress, supervisor)
	leader := waitMetaRuntimeLeader(t, ctx, []string{metaAddress}, []*metaRestartProcess{supervisor}, clientHTTP)
	t.Logf("initial systemd-supervised HashiCorp leader=%s term=%d applied=%d",
		leader.status.NodeID, leader.status.Term, leader.status.Applied)

	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: "http://" + metaAddress, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
			AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
		})
		if err != nil {
			t.Fatalf("dial systemd-supervised HashiCorp Meta: %v", err)
		}
		return client
	}
	client := dial()
	baseline := metaRestartPayload("systemd supervisor baseline", 1<<16)
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatalf("close pre-restart client: %v", err)
	}

	children, err := supervisedChildPIDs(oldMainPID)
	if err != nil || len(children) != 1 {
		t.Fatalf("initial systemd supervisor children=%v err=%v, want exactly one owned child", children, err)
	}
	oldChild := children[0]
	if err := syscall.Kill(oldMainPID, syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL systemd supervisor pid %d: %v", oldMainPID, err)
	}
	t.Logf("SIGKILLed systemd supervisor pid=%d child=%d; waiting for Restart=on-failure", oldMainPID, oldChild)
	newMainPID, newInvocation := waitSystemdUnitRestart(t, unit, oldMainPID, oldInvocation, 30*time.Second)
	if ppid, err := metaRestartProcParentPID(newMainPID); err != nil || ppid != 1 {
		t.Fatalf("restarted systemd supervisor pid=%d ppid=%d err=%v, want init parent", newMainPID, ppid, err)
	}
	if err := appendSystemdUnitEvidence(root, unit, newMainPID, 1, newInvocation); err != nil {
		t.Fatalf("record restarted systemd invocation: %v", err)
	}
	newChildren := waitSupervisedChildReplacement(t, ctx, newMainPID, oldChild)
	t.Logf("systemd restarted supervisor pid=%d invocation=%s child=%d (NRestarts=%s)",
		newMainPID, newInvocation, newChildren, strings.TrimSpace(mustSystemdShow(t, unit, "NRestarts")))
	waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddress, supervisor)

	client = dial()
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	post := metaRestartPayload("systemd supervisor post restart", 1<<15)
	writeMetaRestartFile(t, ctx, client, "post-systemd-restart.bin", post)
	readMetaRestartFile(t, ctx, client, "post-systemd-restart.bin", post)
	if err := client.Close(); err != nil {
		t.Fatalf("close post-restart client: %v", err)
	}

	logBody, err := os.ReadFile(filepath.Join(root, "meta-systemd-supervisor.log"))
	if err != nil {
		t.Fatal(err)
	}
	starts := bytes.Count(logBody, []byte("compactfs HashiCorp Meta supervisor started attempt=1 child_pid="))
	if starts < 2 {
		t.Fatalf("systemd supervisor log has %d supervisor starts, want at least 2:\n%s", starts, logBody)
	}
	for _, want := range []string{
		"compactfs HashiCorp Meta supervisor started attempt=1 child_pid=" + fmt.Sprint(oldChild),
		"compactfs HashiCorp Meta supervisor started attempt=1 child_pid=" + fmt.Sprint(newChildren),
	} {
		if !bytes.Contains(logBody, []byte(want)) {
			t.Fatalf("systemd supervisor log missing %q:\n%s", want, logBody)
		}
	}

	_, _ = runSystemctl("stop", unit)
	if err := waitSystemdUnitInactive(unit, 15*time.Second); err != nil {
		t.Fatalf("systemd unit %s did not stop: %v", unit, err)
	}
	for i := range dataProcesses {
		dataProcesses[i].terminate(t)
	}
	waitMetaRestartPortFree(t, metaAddress, 10*time.Second)
	waitMetaRestartPortFree(t, hashicorpAddress, 10*time.Second)
	for _, address := range dataAddresses {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	if alive := metaRestartPIDAlive(newChildren); alive {
		t.Fatalf("systemd-stopped supervisor left child %d alive", newChildren)
	}
	t.Logf("systemd unit stopped; supervised Meta child and all listen ports released")
}

// startSystemdSupervisorProcess starts a transient systemd unit that runs the
// product supervisor and returns both the product-process fixture and the
// external unit handle. The unit is the parent/reaper, so the returned
// metaRestartProcess must not try to signal a discovered PID directly.
func startSystemdSupervisorProcess(t *testing.T, root, temp, name, binary string, args []string, properties []string) (*metaRestartProcess, *externalMetaChild) {
	t.Helper()
	external, err := startExternalMetaChildSystemdProperties(root, temp, name, append([]string{binary}, productCommandArgs(args)...), properties)
	if err != nil {
		t.Fatalf("start %s under systemd: %v", name, err)
	}
	logPath := filepath.Join(root, name+".log")
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		_ = external.stop(syscall.SIGKILL)
		t.Fatal(err)
	}
	process := &metaRestartProcess{name: name, root: root, log: log, done: make(chan struct{}), external: external}
	process.cmd = &exec.Cmd{Process: &os.Process{Pid: external.cmd.Process.Pid}}
	process.startTime, err = metaRestartProcStartTime(external.cmd.Process.Pid)
	if err != nil {
		_ = external.stop(syscall.SIGKILL)
		_ = log.Close()
		t.Fatalf("record systemd supervisor ownership: %v", err)
	}
	go func() {
		for !external.hasExited() {
			time.Sleep(20 * time.Millisecond)
		}
		process.mu.Lock()
		process.exitErr, process.exited = external.exitError(), true
		process.mu.Unlock()
		close(process.done)
	}()
	t.Logf("started %s as systemd unit=%s pid=%d log=%s", name, external.unit, external.cmd.Process.Pid, logPath)
	return process, external
}

func systemdUnitProperty(unit, property string) (string, error) {
	output, err := runSystemctl("show", "-p", property, "--value", unit)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(output), nil
}

func mustSystemdShow(t *testing.T, unit string, properties ...string) string {
	t.Helper()
	args := []string{"show"}
	for _, property := range properties {
		args = append(args, "-p", property)
	}
	args = append(args, unit)
	output, err := runSystemctl(args...)
	if err != nil {
		t.Fatalf("systemctl show %s: %v: %s", unit, err, strings.TrimSpace(output))
	}
	return output
}

func waitSystemdUnitRestart(t *testing.T, unit string, oldPID int, oldInvocation string, timeout time.Duration) (int, string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastPID int
	var lastInvocation, lastState, lastRestarts string
	for time.Now().Before(deadline) {
		pidText, _ := systemdUnitProperty(unit, "MainPID")
		pid, _ := strconv.Atoi(pidText)
		invocation, _ := systemdUnitProperty(unit, "InvocationID")
		state, _ := systemdUnitProperty(unit, "ActiveState")
		restarts, _ := systemdUnitProperty(unit, "NRestarts")
		lastPID, lastInvocation, lastState, lastRestarts = pid, invocation, state, restarts
		if state == "active" && pid > 0 && pid != oldPID && invocation != "" && invocation != oldInvocation && restarts != "" && restarts != "0" {
			return pid, invocation
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("systemd unit %s did not restart from pid=%d invocation=%s: pid=%d invocation=%s state=%s nrestarts=%s",
		unit, oldPID, oldInvocation, lastPID, lastInvocation, lastState, lastRestarts)
	return 0, ""
}

func metaRestartPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}
