//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// This opt-in regression uses one already-built product binary for every role.
// The Meta is SIGKILLed after a real admin snapshot and a committed tail write,
// then restarted on the same NodeID and endpoint after only authority.db is
// removed. Raft's durable snapshot/WAL and the ahead native databases remain.
// A successful restart therefore proves the Self-NodeID InstallSnapshotBase
// startup path, not an in-process fixture or cross-NodeID rebase.
func TestMetaAuthorityBaseInstallRealProcessRestart(t *testing.T) {
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	binaryInfo, err := os.Stat(binary)
	if err != nil {
		t.Fatalf("stat product binary: %v", err)
	}
	if !binaryInfo.Mode().IsRegular() || binaryInfo.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	binaryDigest, err := metaRestartFileSHA256(binary)
	if err != nil {
		t.Fatal(err)
	}

	workRoot := os.Getenv("CPFS_META_RESTART_WORK_ROOT")
	if workRoot == "" {
		workRoot = os.TempDir()
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-meta-restart-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keepArtifacts := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	t.Logf("Meta authority restart artifacts: %s", root)

	started := time.Now()
	report := map[string]any{
		"binary":             binary,
		"binary_bytes":       binaryInfo.Size(),
		"binary_sha256":      binaryDigest,
		"topology":           "one host, loopback TCP, 1 Meta + 3 Data subprocesses",
		"restart_scope":      "same config, same Meta NodeID, same allocated Meta endpoint",
		"fault":              "SIGKILL Meta, remove authority/authority.db, retain Raft snapshot/WAL and native targets",
		"snapshot_command":   "server snapshot create over authenticated admin control RPC",
		"sync_boundary":      "client Sync(ctx, true) before snapshot and after tail/probe writes",
		"isolated_from_user": true,
	}
	var reportMu sync.Mutex
	setReport := func(key string, value any) {
		reportMu.Lock()
		report[key] = value
		reportMu.Unlock()
	}
	var processes []*metaRestartProcess
	var commands [][]string
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		commands = append(commands, append([]string{binary}, args...))
		process := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, process)
		setReport(name+"_pid", process.cmd.Process.Pid)
		return process
	}
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].terminate(t)
		}
		reportMu.Lock()
		report["success"] = !t.Failed()
		report["elapsed_seconds"] = time.Since(started).Seconds()
		report["commands"] = commands
		reportMu.Unlock()
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if data, marshalErr := json.MarshalIndent(report, "", "  "); marshalErr == nil {
			if writeErr := os.WriteFile(filepath.Join(root, "report.json"), append(data, '\n'), 0o600); writeErr != nil {
				t.Errorf("write process report: %v", writeErr)
			}
		} else {
			t.Errorf("marshal process report: %v", marshalErr)
		}
		if t.Failed() || keepArtifacts {
			t.Logf("retained Meta authority restart artifacts: %s", root)
			return
		}
		if removeErr := os.RemoveAll(root); removeErr != nil {
			t.Errorf("remove successful isolated artifacts: %v", removeErr)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: time.Second}
	defer clientHTTP.CloseIdleConnections()

	listeners := make([]net.Listener, 0, 5)
	for len(listeners) < 5 {
		listener, listenErr := net.Listen("tcp", "127.0.0.1:0")
		if listenErr != nil {
			for _, current := range listeners {
				_ = current.Close()
			}
			t.Fatal(listenErr)
		}
		listeners = append(listeners, listener)
	}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			t.Fatalf("close isolated address reservation: %v", err)
		}
	}
	metaAddress := addresses[0]
	metaURL := "http://" + metaAddress
	// Keep the Meta's optional gateway registration on an unused address owned by
	// this test. Its default 127.0.0.1:7420 could belong to a user service.
	gatewayURL := "http://" + addresses[4]
	setReport("isolated_gateway_endpoint", gatewayURL)
	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	initArgs := []string{
		"server", "init", "--directory", credentials,
		"--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", metaURL,
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary, initArgs...)
	setReport("init_output", strings.TrimSpace(string(initResult.stdout)))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	metaConfigPath := filepath.Join(credentials, "meta.json")
	metaConfig, err := cluster.LoadConfig(metaConfigPath)
	if err != nil {
		t.Fatal(err)
	}
	if metaConfig.Consensus == nil || metaConfig.ReplicaID == "" {
		t.Fatalf("initialized Meta lacks weighted consensus identity: %+v", metaConfig.Consensus)
	}
	setReport("meta_node_id", metaConfig.ReplicaID)
	setReport("meta_peer_node_id", "raft:"+metaConfig.Consensus.GroupID)

	metaState := filepath.Join(root, "meta")
	metaArgs := []string{
		"server", "meta", "-c", emptyConfig, "--cluster-config", metaConfigPath,
		"--listen", metaAddress, "--metadata", filepath.Join(metaState, "namespace.db"),
		"--cluster-index", filepath.Join(metaState, "placement.db"),
		"--authority-directory", filepath.Join(metaState, "authority"),
		"--cache", "", "--writeback=false", "--metadata-backup=false",
		"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
		"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
		"--gw", gatewayURL,
	}
	meta := start("meta-before", metaArgs...)
	dataAddresses := append([]string(nil), addresses[1:4]...)
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("data-%d", i)
		address := dataAddresses[i-1]
		start(id, "server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, id+".json"),
			"--listen", address, "--advertise", "http://"+address,
			"--directory", filepath.Join(root, id), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", metaURL)
	}
	for i, address := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, processes[i+1])
	}
	initialStatus := waitMetaRestartActive(t, ctx, metaURL, meta, clientHTTP)
	t.Logf("initial Meta active: node=%s term=%d activation=%d last=%d applied=%d",
		initialStatus.NodeID, initialStatus.Term, initialStatus.Activation, initialStatus.Last, initialStatus.Applied)
	setReport("initial_status", initialStatus)

	clientPath := filepath.Join(credentials, "client.json")
	clientIdentity, err := cluster.LoadConfig(clientPath)
	if err != nil {
		t.Fatal(err)
	}
	dial := func() *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		client, dialErr := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: metaURL, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID,
			AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey,
		})
		if dialErr != nil {
			t.Fatalf("dial client through product Meta: %v", dialErr)
		}
		return client
	}
	baseline := metaRestartPayload("baseline before applied snapshot", 1<<19)
	tail := metaRestartPayload("tail committed after applied snapshot", 3<<17)
	client := dial()
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatalf("close baseline client: %v", err)
	}
	t.Logf("baseline committed before snapshot: bytes=%d", len(baseline))

	snapshotResult := runMetaRestartCLI(t, ctx, root, temp, "snapshot-create", binary,
		"server", "snapshot", "create", "-c", emptyConfig,
		"--cluster-config", filepath.Join(credentials, "admin.json"),
		"--server", metaURL, "--timeout", "1m")
	var snapshot clustermeta.SnapshotCreateResult
	if err := json.Unmarshal(snapshotResult.stdout, &snapshot); err != nil {
		t.Fatalf("decode server snapshot create response %q: %v", snapshotResult.stdout, err)
	}
	if snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 || snapshot.Bytes <= 0 ||
		len(snapshot.SHA256) != 64 || snapshot.Applied < snapshot.LastIncludedIndex {
		t.Fatalf("invalid admin snapshot result: %+v", snapshot)
	}
	setReport("snapshot", snapshot)
	t.Logf("admin snapshot created: generation=%d raft_index=%d term=%d bytes=%d sha256=%s",
		snapshot.Generation, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, snapshot.Bytes, snapshot.SHA256)

	// The tail is committed after the admin cut, so startup can only recover it
	// by replaying the retained Raft WAL after installing the snapshot base.
	client = dial()
	writeMetaRestartFile(t, ctx, client, "tail.bin", tail)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	if err := client.Close(); err != nil {
		t.Fatalf("close tail client: %v", err)
	}
	t.Logf("tail committed after snapshot: bytes=%d", len(tail))

	meta.killNine(t)
	setReport("meta_stop", fmt.Sprintf("SIGKILL via os.Process.Kill pid=%d", meta.cmd.Process.Pid))
	t.Logf("Meta stopped for recovery with SIGKILL pid=%d", meta.cmd.Process.Pid)
	waitMetaRestartPortFree(t, metaAddress, 10*time.Second)

	authorityDirectory := filepath.Join(metaState, "authority")
	authorityDatabase := filepath.Join(authorityDirectory, "authority.db")
	if info, err := os.Stat(authorityDatabase); err != nil || info.Size() == 0 {
		t.Fatalf("Authority database was not present before deletion: info=%v err=%v", info, err)
	}
	if err := os.Remove(authorityDatabase); err != nil {
		t.Fatalf("remove only Authority database: %v", err)
	}
	if _, err := os.Lstat(authorityDatabase); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Authority database remains after deletion: %v", err)
	}
	raftWAL := filepath.Join(authorityDirectory, "raft", "weighted-raft.db")
	raftSnapshot := filepath.Join(authorityDirectory, "raft", "weighted-raft.snapshot")
	walInfo, err := os.Stat(raftWAL)
	if err != nil {
		t.Fatalf("retained Raft WAL missing after Authority deletion: %v", err)
	}
	snapshotInfo, err := os.Stat(raftSnapshot)
	if err != nil {
		t.Fatalf("retained Raft snapshot missing after Authority deletion: %v", err)
	}
	if walInfo.Size() == 0 || snapshotInfo.Size() == 0 {
		t.Fatalf("retained Raft state is empty: wal=%d snapshot=%d", walInfo.Size(), snapshotInfo.Size())
	}
	setReport("retained_raft", map[string]any{
		"wal": raftWAL, "wal_bytes": walInfo.Size(),
		"snapshot": raftSnapshot, "snapshot_bytes": snapshotInfo.Size(),
	})
	t.Logf("deleted Authority DB only; retained Raft WAL bytes=%d snapshot bytes=%d",
		walInfo.Size(), snapshotInfo.Size())

	meta = start("meta-after", metaArgs...)
	restoredStatus := waitMetaRestartActive(t, ctx, metaURL, meta, clientHTTP)
	if restoredStatus.NodeID != initialStatus.NodeID {
		t.Fatalf("restarted Meta NodeID=%q want=%q", restoredStatus.NodeID, initialStatus.NodeID)
	}
	setReport("restored_status", restoredStatus)
	t.Logf("restored Meta active: node=%s term=%d activation=%d last=%d applied=%d",
		restoredStatus.NodeID, restoredStatus.Term, restoredStatus.Activation, restoredStatus.Last, restoredStatus.Applied)

	client = dial()
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	probe := metaRestartPayload("post-restore commit probe", 1<<17)
	writeMetaRestartFile(t, ctx, client, "probe.bin", probe)
	readMetaRestartFile(t, ctx, client, "probe.bin", probe)
	if err := client.Close(); err != nil {
		t.Fatalf("close restored client: %v", err)
	}
	t.Logf("restored files read exactly and new probe committed: baseline=%d tail=%d probe=%d",
		len(baseline), len(tail), len(probe))

	backups, err := filepath.Glob(filepath.Join(authorityDirectory, ".authority.db.backup-*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(backups) == 0 {
		t.Fatal("Authority base install did not retain .authority.db.backup-*")
	}
	backupStatuses := make([]clustermeta.Status, 0, len(backups))
	emptyBackup := false
	for _, path := range backups {
		file, openErr := os.Open(path)
		if openErr != nil {
			t.Fatal(openErr)
		}
		status, inspectErr := clustermeta.InspectRecord(file)
		closeErr := file.Close()
		if err = errors.Join(inspectErr, closeErr); err != nil {
			t.Fatalf("inspect Authority backup %s: %v", path, err)
		}
		if status.NodeID != metaConfig.ReplicaID || status.ClusterID != metaConfig.ClusterID {
			t.Fatalf("Authority backup identity differs from restarted config: %+v", status)
		}
		backupStatuses = append(backupStatuses, status)
		emptyBackup = emptyBackup || status.Last == 0
	}
	if !emptyBackup {
		t.Fatalf("Authority backups were retained but none is the empty Last=0 baseline: %+v", backupStatuses)
	}
	setReport("authority_backups", map[string]any{"paths": backups, "statuses": backupStatuses})
	t.Logf("retained Authority backup count=%d empty_last_zero=%t", len(backups), emptyBackup)

	for i := len(processes) - 1; i >= 0; i-- {
		processes[i].terminate(t)
	}
	for _, address := range append([]string{metaAddress}, dataAddresses...) {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	setReport("clean_shutdown", "all owned child processes exited via SIGTERM and released their listeners")
	t.Logf("all owned child processes exited cleanly and released Meta/Data listeners")
}

type metaRestartCLIResult struct {
	stdout []byte
	stderr []byte
}

func runMetaRestartCLI(t *testing.T, ctx context.Context, root, temp, label, binary string, args ...string) metaRestartCLIResult {
	t.Helper()
	stdoutPath := filepath.Join(root, label+".stdout.log")
	stderrPath := filepath.Join(root, label+".stderr.log")
	stdoutFile, err := os.OpenFile(stdoutPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	stderrFile, err := os.OpenFile(stderrPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		_ = stdoutFile.Close()
		t.Fatal(err)
	}
	commandCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	command := exec.CommandContext(commandCtx, binary, args...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	command.Stdout, command.Stderr = stdoutFile, stderrFile
	runErr := command.Run()
	stdoutClose, stderrClose := stdoutFile.Close(), stderrFile.Close()
	if err = errors.Join(runErr, stdoutClose, stderrClose); err != nil {
		stdout, _ := os.ReadFile(stdoutPath)
		stderr, _ := os.ReadFile(stderrPath)
		t.Fatalf("%s failed: %v\nstdout:\n%s\nstderr:\n%s", label, err, stdout, stderr)
	}
	stdout, err := os.ReadFile(stdoutPath)
	if err != nil {
		t.Fatal(err)
	}
	stderr, err := os.ReadFile(stderrPath)
	if err != nil {
		t.Fatal(err)
	}
	return metaRestartCLIResult{stdout: stdout, stderr: stderr}
}

type metaRestartProcess struct {
	name      string
	root      string
	cmd       *exec.Cmd
	log       *os.File
	done      chan struct{}
	startTime string
	stopOnce  sync.Once
	external  *externalMetaChild

	mu      sync.Mutex
	exitErr error
	exited  bool
}

func startMetaRestartProcess(t *testing.T, root, temp, name, binary string, args []string) *metaRestartProcess {
	t.Helper()
	logPath := filepath.Join(root, name+".log")
	if os.Getenv(metaSystemdSupervisorEnv) == "1" {
		external, err := startExternalMetaChild(root, temp, name, append([]string{binary}, productCommandArgs(args)...))
		if err != nil {
			t.Fatalf("start %s under systemd: %v", name, err)
		}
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
			t.Fatal(err)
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
		t.Logf("started %s under systemd unit=%s pid=%d log=%s", name, external.unit, external.cmd.Process.Pid, logPath)
		return process
	}
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(binary, args...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	command.Stdout, command.Stderr = log, log
	process := &metaRestartProcess{name: name, root: root, cmd: command, log: log, done: make(chan struct{})}
	if err := command.Start(); err != nil {
		_ = log.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	process.startTime, err = metaRestartProcStartTime(command.Process.Pid)
	if err != nil {
		_ = command.Process.Kill()
		_ = command.Wait()
		_ = log.Close()
		t.Fatalf("record ownership of %s pid=%d: %v", name, command.Process.Pid, err)
	}
	go func() {
		err := command.Wait()
		process.mu.Lock()
		process.exitErr, process.exited = err, true
		process.mu.Unlock()
		close(process.done)
	}()
	t.Logf("started %s pid=%d log=%s", name, command.Process.Pid, logPath)
	return process
}

func (p *metaRestartProcess) exitState() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited, p.exitErr
}

func (p *metaRestartProcess) ownsPID() bool {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return false
	}
	pid := p.cmd.Process.Pid
	cmdline, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
	if err != nil || !bytes.Contains(cmdline, []byte(p.root)) {
		return false
	}
	startTime, err := metaRestartProcStartTime(pid)
	return err == nil && startTime == p.startTime
}

func (p *metaRestartProcess) terminate(t *testing.T) {
	t.Helper()
	p.stop(t, syscall.SIGTERM, false)
}

func (p *metaRestartProcess) killNine(t *testing.T) {
	t.Helper()
	p.stop(t, syscall.SIGKILL, true)
}

func (p *metaRestartProcess) stop(t *testing.T, signal syscall.Signal, expectKilled bool) {
	t.Helper()
	p.stopOnce.Do(func() {
		if p.external != nil {
			if err := p.external.stop(signal); err != nil {
				t.Errorf("stop %s under systemd: %v", p.name, err)
			}
			select {
			case <-p.done:
			case <-time.After(15 * time.Second):
				t.Errorf("%s systemd unit did not exit after %v", p.name, signal)
			}
			_ = p.log.Close()
			return
		}
		exited, exitErr := p.exitState()
		if exited {
			if signal == syscall.SIGKILL && exitErr == nil {
				t.Errorf("%s exited cleanly instead of being SIGKILLed", p.name)
			}
			_ = p.log.Close()
			return
		}
		if !p.ownsPID() {
			t.Errorf("refusing to signal %s pid=%d: process no longer matches root %s and start time %s",
				p.name, p.cmd.Process.Pid, p.root, p.startTime)
			_ = p.log.Close()
			return
		}
		if err := p.cmd.Process.Signal(signal); err != nil {
			t.Errorf("signal %s pid=%d with %v: %v", p.name, p.cmd.Process.Pid, signal, err)
			_ = p.log.Close()
			return
		}
		select {
		case <-p.done:
		case <-time.After(10 * time.Second):
			if p.ownsPID() {
				_ = p.cmd.Process.Kill()
			}
			<-p.done
			t.Errorf("%s pid=%d did not exit after %v", p.name, p.cmd.Process.Pid, signal)
		}
		_, exitErr = p.exitState()
		if expectKilled {
			if exitErr == nil || !strings.Contains(exitErr.Error(), "killed") {
				t.Errorf("%s expected SIGKILL exit status, got %v", p.name, exitErr)
			}
		} else if exitErr != nil {
			t.Errorf("%s exit: %v", p.name, exitErr)
		}
		_ = p.log.Close()
	})
}

func waitMetaRestartProcessHealth(t *testing.T, ctx context.Context, endpoint string, process *metaRestartProcess) {
	t.Helper()
	client := &http.Client{Transport: metaRestartTransport(), Timeout: 500 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(20 * time.Second)
	var last error
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if exited, exitErr := process.exitState(); exited {
			t.Fatalf("%s pid=%d exited before health: %v; log=%s", process.name, process.cmd.Process.Pid, exitErr, filepath.Join(process.root, process.name+".log"))
		}
		response, err := client.Get(endpoint + "/healthz")
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return
			}
			last = fmt.Errorf("health status %d", response.StatusCode)
		} else {
			last = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s health timeout at %s: %v ctx=%v log=%s", process.name, endpoint, last, ctx.Err(), filepath.Join(process.root, process.name+".log"))
}

func waitMetaRestartActive(t *testing.T, ctx context.Context, endpoint string, process *metaRestartProcess, client *http.Client) clustermeta.Status {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last clustermeta.Status
	var lastErr error
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if exited, exitErr := process.exitState(); exited {
			t.Fatalf("%s pid=%d exited before active: %v; log=%s", process.name, process.cmd.Process.Pid, exitErr, filepath.Join(process.root, process.name+".log"))
		}
		response, err := client.Get(endpoint + "/healthz")
		if err == nil {
			healthOK := response.StatusCode == http.StatusOK
			_ = response.Body.Close()
			if healthOK {
				response, err = client.Get(endpoint + "/replicaz")
				if err == nil {
					decodeErr := json.NewDecoder(response.Body).Decode(&last)
					_ = response.Body.Close()
					lastErr = decodeErr
					if decodeErr == nil && last.Active && last.Ready && last.Role == clustermeta.Leader && !last.Pending {
						return last
					}
				} else {
					lastErr = err
				}
			}
		} else {
			lastErr = err
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("Meta did not become active at %s: last=%+v err=%v ctx=%v log=%s",
		endpoint, last, lastErr, ctx.Err(), filepath.Join(process.root, process.name+".log"))
	return clustermeta.Status{}
}

func waitMetaRestartPortFree(t *testing.T, address string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		listener, err := net.Listen("tcp", address)
		if err == nil {
			returnErr := listener.Close()
			if returnErr != nil {
				t.Fatalf("close released-port probe %s: %v", address, returnErr)
			}
			return
		}
		last = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("Meta endpoint %s was not released within %v: %v", address, timeout, last)
}

func writeMetaRestartFile(t *testing.T, ctx context.Context, client *clusterfs.Client, name string, raw []byte) {
	t.Helper()
	file, err := client.CreateData(ctx, 1, name, 0)
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	if n, err := file.WriteAt(ctx, raw, 0); err != nil || n != len(raw) {
		_ = file.Close(ctx)
		t.Fatalf("write %s: n=%d want=%d err=%v", name, n, len(raw), err)
	}
	if err := file.Sync(ctx, true); err != nil {
		_ = file.Close(ctx)
		t.Fatalf("backend sync %s: %v", name, err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatalf("close %s: %v", name, err)
	}
}

func readMetaRestartFile(t *testing.T, ctx context.Context, client *clusterfs.Client, name string, want []byte) {
	t.Helper()
	entry, err := client.Lookup(ctx, 1, name)
	if err != nil {
		t.Fatalf("lookup %s: %v", name, err)
	}
	file, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatalf("open %s inode=%d: %v", name, entry.Inode, err)
	}
	got := make([]byte, len(want)+1)
	n, readErr := file.ReadAt(ctx, got, 0)
	closeErr := file.Close(ctx)
	if readErr != io.EOF || n != len(want) || !bytes.Equal(got[:n], want) {
		t.Fatalf("read %s: n=%d want=%d err=%v equal=%t close=%v",
			name, n, len(want), readErr, bytes.Equal(got[:n], want), closeErr)
	}
	if closeErr != nil {
		t.Fatalf("close read handle %s: %v", name, closeErr)
	}
}

func metaRestartPayload(label string, size int) []byte {
	raw := make([]byte, size)
	seed := sha256.Sum256([]byte(label))
	for i := range raw {
		raw[i] = seed[i%len(seed)] ^ byte(i*131)
	}
	copy(raw, label)
	return raw
}

func metaRestartTransport() *http.Transport {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return transport
}

func metaRestartEnvironment(environment []string, temp string) []string {
	result := make([]string, 0, len(environment)+1)
	for _, value := range environment {
		if strings.HasPrefix(value, "TMPDIR=") {
			continue
		}
		result = append(result, value)
	}
	return append(result, "TMPDIR="+temp)
}

func metaRestartProcStartTime(pid int) (string, error) {
	body, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return "", err
	}
	end := bytes.LastIndexByte(body, ')')
	if end < 0 || end+2 >= len(body) {
		return "", errors.New("malformed /proc stat")
	}
	fields := strings.Fields(string(body[end+2:]))
	// After comm, fields starts at the proc field-3 state. starttime is field 22.
	if len(fields) <= 19 {
		return "", errors.New("short /proc stat")
	}
	return fields[19], nil
}

func metaRestartFileSHA256(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func logMetaRestartArtifacts(t *testing.T, root string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Errorf("read retained artifacts %s: %v", root, err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		path := filepath.Join(root, entry.Name())
		body, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Errorf("read %s: %v", path, readErr)
			continue
		}
		const maximum = 64 << 10
		if len(body) > maximum {
			body = append([]byte("...[truncated]...\n"), body[len(body)-maximum:]...)
		}
		t.Logf("%s:\n%s", path, body)
	}
}
