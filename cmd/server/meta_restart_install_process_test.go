//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaRuntimeSnapshotInstallAutoRestartRealProcess exercises the complete
// product path with three real Meta and three real Data subprocesses. A
// follower is stopped while the leader creates an applied snapshot and commits
// a tail. When the follower resumes, the leader's InstallSnapshot overtakes its
// local Authority journal. The same PID must exit MetaServer.Run, release its
// listener and database locks, reinstall the pending Authority/native bases in
// a fresh Run, and replay the tail before another Meta is stopped and the
// original file is read through the elected replacement.
func TestMetaRuntimeSnapshotInstallAutoRestartRealProcess(t *testing.T) {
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
	root, err := os.MkdirTemp(workRoot, "compactfs-meta-install-restart-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keepArtifacts := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	t.Logf("Meta runtime InstallSnapshot restart artifacts: %s", root)

	started := time.Now()
	report := map[string]any{
		"binary":             binary,
		"binary_bytes":       binaryInfo.Size(),
		"binary_sha256":      binaryDigest,
		"topology":           "one host, loopback TCP, 3 Meta + 3 Data product subprocesses",
		"restart_scope":      "same product process/PID; fresh MetaServer.Run after every resource owner returned",
		"fault":              "SIGKILL one follower before leader snapshot and tail commit; runtime InstallSnapshot on restart",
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
			t.Logf("retained Meta runtime InstallSnapshot restart artifacts: %s", root)
			return
		}
		if removeErr := os.RemoveAll(root); removeErr != nil {
			t.Errorf("remove successful isolated artifacts: %v", removeErr)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()

	// Reserve seven loopback addresses: three Meta, three Data and one isolated
	// gateway registration target that must never touch a user service.
	listeners := make([]net.Listener, 0, 7)
	addresses := make([]string, 0, 7)
	for len(addresses) < 7 {
		listener, listenErr := net.Listen("tcp", "127.0.0.1:0")
		if listenErr != nil {
			for _, current := range listeners {
				_ = current.Close()
			}
			t.Fatal(listenErr)
		}
		listeners = append(listeners, listener)
		addresses = append(addresses, listener.Addr().String())
	}
	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			t.Fatalf("close isolated address reservation: %v", err)
		}
	}
	metaAddresses := addresses[:3]
	dataAddresses := addresses[3:6]
	gatewayURL := "http://" + addresses[6]
	setReport("isolated_gateway_endpoint", gatewayURL)

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		// Keep one voting member with priority zero. The two campaigners then
		// alternate leadership initially, and after the old leader stops only the
		// recovered campaigner can win. This makes final readback prove service
		// through the follower which actually performed the runtime restart.
		priority := uint32(0)
		if i < 2 {
			priority = uint32(100 - i)
		}
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, priority))
	}
	initArgs := []string{
		"server", "init", "--directory", credentials,
		"--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://" + metaAddresses[0],
		"--meta-raft-members", strings.Join(specs, ","),
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary, initArgs...)
	setReport("init_output", strings.TrimSpace(string(initResult.stdout)))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	load := func(name string) cluster.Config {
		t.Helper()
		cfg, loadErr := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		return cfg
	}
	metaConfigs := make([]cluster.Config, 3)
	metaArgs := make([][]string, 3)
	for i := range metaConfigs {
		name := fmt.Sprintf("meta-%d", i+1)
		metaConfigs[i] = load(name)
		if metaConfigs[i].Consensus == nil || len(metaConfigs[i].Consensus.Members) != 3 {
			t.Fatalf("%s has invalid consensus membership: %+v", name, metaConfigs[i].Consensus)
		}
		state := filepath.Join(root, name)
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaAddresses[i],
			"--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false",
			"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
			"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL,
		}
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	startMeta := func(i int, label string) *metaRestartProcess {
		t.Helper()
		process := start(label, metaArgs[i]...)
		metaProcesses[i] = process
		return process
	}
	for i := range metaProcesses {
		startMeta(i, fmt.Sprintf("meta-%d-initial", i+1))
	}

	dataProcesses := make([]*metaRestartProcess, 3)
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("data-%d", i+1)
		address := dataAddresses[i]
		dataProcesses[i] = start(id, "server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, id+".json"),
			"--listen", address, "--advertise", "http://"+address,
			"--directory", filepath.Join(root, id), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", "http://"+metaAddresses[0])
	}
	for i, address := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, dataProcesses[i])
	}

	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	setReport("initial_leader", leader.status)
	t.Logf("initial Meta leader: index=%d node=%s term=%d", leader.index, leader.status.NodeID, leader.status.Term)

	clientIdentity := load("client")
	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		client, dialErr := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID,
			AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey,
		})
		if dialErr != nil {
			t.Fatalf("dial client through product Meta: %v", dialErr)
		}
		return client
	}
	baseline := metaRestartPayload("baseline before runtime InstallSnapshot", 1<<19)
	client := dial("http://" + metaAddresses[leader.index])
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatalf("close baseline client: %v", err)
	}
	t.Logf("baseline replicated through all three Meta replicas: bytes=%d", len(baseline))

	followerIndex := -1
	for i, cfg := range metaConfigs {
		if i == leader.index {
			continue
		}
		for _, member := range cfg.Consensus.Members {
			if member.ID == cfg.ReplicaID && member.Priority > 0 {
				followerIndex = i
			}
		}
	}
	if followerIndex < 0 {
		t.Fatal("no campaigner follower available for runtime restart")
	}
	followerName := fmt.Sprintf("meta-%d", followerIndex+1)
	followerState := filepath.Join(root, followerName)
	followerSnapshot := filepath.Join(followerState, "authority", "raft", "weighted-raft.snapshot")
	if _, err := os.Lstat(followerSnapshot); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("follower unexpectedly had a snapshot before runtime install: %v", err)
	}
	oldFollower := metaProcesses[followerIndex]
	oldFollower.killNine(t)
	metaProcesses[followerIndex] = nil
	waitMetaRestartPortFree(t, metaAddresses[followerIndex], 10*time.Second)
	setReport("stopped_follower", map[string]any{
		"index": followerIndex, "node_id": metaConfigs[followerIndex].ReplicaID,
		"pid": oldFollower.cmd.Process.Pid, "snapshot_before": false,
	})
	t.Logf("stopped follower %s pid=%d; leader still has a two-Meta quorum",
		metaConfigs[followerIndex].ReplicaID, oldFollower.cmd.Process.Pid)

	leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	leaderURL := "http://" + metaAddresses[leader.index]
	// Force the snapshot cut beyond the stopped follower's last persisted Raft
	// index. A cut equal to that index would recover through AppendEntries and
	// would not exercise runtime InstallSnapshot.
	gap := metaRestartPayload("state omitted by the stopped follower", 1<<18)
	client = dial(leaderURL)
	writeMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	if err := client.Close(); err != nil {
		t.Fatalf("close gap client: %v", err)
	}
	snapshotResult := runMetaRestartCLI(t, ctx, root, temp, "snapshot-create", binary,
		"server", "snapshot", "create", "-c", emptyConfig,
		"--cluster-config", filepath.Join(credentials, "admin.json"),
		"--server", leaderURL, "--timeout", "1m")
	var snapshot clustermeta.SnapshotCreateResult
	if err := json.Unmarshal(snapshotResult.stdout, &snapshot); err != nil {
		t.Fatalf("decode server snapshot create response %q: %v", snapshotResult.stdout, err)
	}
	if snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 || snapshot.Bytes <= 0 ||
		len(snapshot.SHA256) != 64 || snapshot.Applied < snapshot.LastIncludedIndex {
		t.Fatalf("invalid admin snapshot result: %+v", snapshot)
	}
	setReport("snapshot", snapshot)
	t.Logf("admin snapshot created with one follower stopped: generation=%d raft_index=%d term=%d bytes=%d",
		snapshot.Generation, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, snapshot.Bytes)

	tail := metaRestartPayload("tail after runtime snapshot", 3<<17)
	client = dial(leaderURL)
	writeMetaRestartFile(t, ctx, client, "tail.bin", tail)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	if err := client.Close(); err != nil {
		t.Fatalf("close tail client: %v", err)
	}
	tailStatus, err := readMetaRuntimeStatus(ctx, leaderURL, clientHTTP)
	if err != nil {
		t.Fatalf("read leader status after tail: %v", err)
	}
	if tailStatus.Last <= snapshot.LastIncludedIndex || tailStatus.Applied < snapshot.LastIncludedIndex {
		t.Fatalf("tail did not advance beyond snapshot cut: snapshot=%+v status=%+v", snapshot, tailStatus)
	}
	setReport("tail_status", tailStatus)
	t.Logf("tail committed beyond snapshot: raft_last=%d applied=%d namespace=%d placement=%d",
		tailStatus.Last, tailStatus.Applied, tailStatus.DomainApplied["namespace"], tailStatus.DomainApplied["placement"])

	restarted := startMeta(followerIndex, fmt.Sprintf("meta-%d-runtime", followerIndex+1))
	if restarted.cmd.Process.Pid == oldFollower.cmd.Process.Pid {
		t.Fatal("kernel reused the stopped follower pid; ownership check is ambiguous")
	}
	restartLog := filepath.Join(root, fmt.Sprintf("meta-%d-runtime.log", followerIndex+1))
	waitMetaRuntimeRestartLog(t, ctx, restarted, restartLog, snapshot)
	waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[followerIndex], restarted, tailStatus, clientHTTP)
	if restarted.hasExited() {
		t.Fatal("runtime-restarted Meta process exited after catch-up")
	}
	t.Logf("follower %s auto-restarted in product pid=%d and caught up to raft_last=%d applied=%d",
		metaConfigs[followerIndex].ReplicaID, restarted.cmd.Process.Pid, tailStatus.Last, tailStatus.Applied)

	installed, err := inspectMetaRuntimeSnapshot(followerSnapshot)
	if err != nil {
		t.Fatalf("inspect installed follower snapshot: %v", err)
	}
	if installed.Generation != snapshot.Generation || installed.LastIncludedIndex != snapshot.LastIncludedIndex ||
		installed.LastIncludedTerm != snapshot.LastIncludedTerm || installed.SHA256 != snapshot.SHA256 {
		t.Fatalf("installed follower snapshot differs from durable admin payload: installed=%+v admin=%+v", installed, snapshot)
	}
	if backups, globErr := filepath.Glob(filepath.Join(followerState, "authority", ".authority.db.backup-*")); globErr != nil {
		t.Fatal(globErr)
	} else if len(backups) == 0 {
		t.Fatal("runtime restart did not retain the replaced Authority journal")
	}
	for _, native := range []string{"namespace.db", "placement.db"} {
		if backups := snapshotBackupPaths(t, filepath.Join(followerState, native)); len(backups) == 0 {
			t.Fatalf("runtime restart did not retain the replaced %s target", native)
		}
	}
	setReport("installed_snapshot", installed)
	t.Logf("follower retained exact installed payload: generation=%d raft_index=%d sha256=%s",
		installed.Generation, installed.LastIncludedIndex, installed.SHA256)

	client = dial(leaderURL)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	probe := metaRestartPayload("post runtime restart commit", 1<<17)
	writeMetaRestartFile(t, ctx, client, "probe.bin", probe)
	readMetaRestartFile(t, ctx, client, "probe.bin", probe)
	if err := client.Close(); err != nil {
		t.Fatalf("close post-restart client: %v", err)
	}

	// Stop the prior leader. The recovered follower remains part of a two-Meta
	// quorum and must still serve the original baseline and tail after election.
	metaProcesses[leader.index].terminate(t)
	metaProcesses[leader.index] = nil
	newLeader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if newLeader.index != followerIndex {
		t.Fatalf("replacement leader index=%d, want runtime-restarted follower index=%d", newLeader.index, followerIndex)
	}
	setReport("post_restart_leader", newLeader.status)
	client = dial("http://" + metaAddresses[newLeader.index])
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	readMetaRestartFile(t, ctx, client, "probe.bin", probe)
	if err := client.Close(); err != nil {
		t.Fatalf("close replacement-leader client: %v", err)
	}
	t.Logf("recovered quorum elected Meta index=%d and served baseline/tail/probe exactly", newLeader.index)

	for _, process := range metaProcesses {
		if process != nil {
			process.terminate(t)
		}
	}
	for _, process := range dataProcesses {
		process.terminate(t)
	}
	allAddresses := append(append([]string(nil), metaAddresses...), dataAddresses...)
	for _, address := range allAddresses {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	for i, cfg := range metaConfigs {
		if err := checkMetaAuthorityReleased(cfg, filepath.Join(root, fmt.Sprintf("meta-%d", i+1))); err != nil {
			t.Fatalf("Meta index=%d retained its Authority database lock after shutdown: %v", i, err)
		}
	}
	setReport("clean_shutdown", "all surviving product subprocesses exited via SIGTERM and released their listeners")
	t.Logf("all surviving Meta/Data subprocesses exited via SIGTERM and released their listeners")
}

type metaRuntimeLeader struct {
	index    int
	endpoint string
	status   clustermeta.Status
}

// metaRuntimeLeaderCensus is deliberately test-only evidence.  It records
// which member HTTP endpoints were reachable and rejects a split-brain view
// before a waiter returns the first leader it happens to observe.
type metaRuntimeLeaderCensus struct {
	statuses    map[int]clustermeta.Status
	unreachable map[int]string
	unready     map[int]string
	leaders     []int
}

func collectMetaRuntimeLeaderCensus(ctx context.Context, addresses []string, processes []*metaRestartProcess, client *http.Client, excluded int) metaRuntimeLeaderCensus {
	census := metaRuntimeLeaderCensus{
		statuses:    make(map[int]clustermeta.Status, len(addresses)),
		unreachable: make(map[int]string),
		unready:     make(map[int]string),
	}
	for i, endpoint := range addresses {
		if i == excluded {
			census.unreachable[i] = "excluded by replacement wait"
			continue
		}
		if i >= len(processes) || processes[i] == nil {
			census.unreachable[i] = "process unavailable"
			continue
		}
		status, reachable, err := readMetaRuntimeCensusStatus(ctx, "http://"+endpoint, client)
		if !reachable {
			census.unreachable[i] = err.Error()
			continue
		}
		census.statuses[i] = status
		if err != nil {
			census.unready[i] = err.Error()
		}
		if status.Active && status.Ready && status.Role == clustermeta.Leader && !status.Pending {
			census.leaders = append(census.leaders, i)
		}
	}
	return census
}

func metaRuntimeLeaderCensusConsistent(census metaRuntimeLeaderCensus, requireLeader bool) bool {
	if len(census.leaders) == 0 {
		return !requireLeader
	}
	if len(census.leaders) != 1 {
		return false
	}
	leader := census.statuses[census.leaders[0]]
	if leader.LeaderID == "" || leader.LeaderID != leader.NodeID || leader.Term == 0 {
		return false
	}
	for _, status := range census.statuses {
		if status.LeaderID != leader.LeaderID || status.Term != leader.Term {
			return false
		}
	}
	return true
}

func logMetaRuntimeLeaderCensus(t *testing.T, census metaRuntimeLeaderCensus) {
	t.Helper()
	t.Logf("Meta leader census reachable=%v unreachable=%v unready=%v active_ready_leaders=%v", sortedMetaRuntimeStatusIndexes(census.statuses), census.unreachable, census.unready, census.leaders)
}

func sortedMetaRuntimeStatusIndexes(statuses map[int]clustermeta.Status) []int {
	indexes := make([]int, 0, len(statuses))
	for index := range statuses {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	return indexes
}

func readMetaRuntimeStatus(ctx context.Context, endpoint string, client *http.Client) (clustermeta.Status, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/replicaz", nil)
	if err != nil {
		return clustermeta.Status{}, err
	}
	response, err := client.Do(request)
	if err != nil {
		return clustermeta.Status{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return clustermeta.Status{}, fmt.Errorf("replicaz status %d", response.StatusCode)
	}
	var status clustermeta.Status
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&status); err != nil {
		return clustermeta.Status{}, err
	}
	return status, nil
}

func readMetaRuntimeCensusStatus(ctx context.Context, endpoint string, client *http.Client) (clustermeta.Status, bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/replicaz", nil)
	if err != nil {
		return clustermeta.Status{}, false, err
	}
	response, err := client.Do(request)
	if err != nil {
		return clustermeta.Status{}, false, err
	}
	defer response.Body.Close()
	var status clustermeta.Status
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&status); err != nil {
		return clustermeta.Status{}, true, err
	}
	if response.StatusCode != http.StatusOK {
		return status, true, fmt.Errorf("replicaz status %d", response.StatusCode)
	}
	return status, true, nil
}

func waitMetaRuntimeLeader(t *testing.T, ctx context.Context, addresses []string, processes []*metaRestartProcess, client *http.Client) metaRuntimeLeader {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for time.Now().Before(deadline) && ctx.Err() == nil {
		for i, process := range processes {
			if process != nil && process.hasExited() {
				t.Fatalf("Meta index=%d process exited before leadership: %v; log=%s",
					i, process.exitError(), filepath.Join(process.root, process.name+".log"))
			}
		}
		census := collectMetaRuntimeLeaderCensus(ctx, addresses, processes, client, -1)
		if len(census.leaders) > 1 {
			t.Fatalf("multiple active Meta leaders: statuses=%+v", census.statuses)
		}
		if len(census.leaders) == 1 {
			i := census.leaders[0]
			status := census.statuses[i]
			health, healthErr := client.Get("http://" + addresses[i] + "/healthz")
			if healthErr == nil {
				body, _ := io.ReadAll(io.LimitReader(health.Body, 4096))
				_ = health.Body.Close()
				if health.StatusCode == http.StatusOK && metaRuntimeLeaderCensusConsistent(census, true) {
					logMetaRuntimeLeaderCensus(t, census)
					return metaRuntimeLeader{index: i, endpoint: "http://" + addresses[i], status: status}
				}
				last = fmt.Sprintf("index=%d active but health=%d or census not converged: %s", i, health.StatusCode, strings.TrimSpace(string(body)))
			} else {
				last = fmt.Sprintf("index=%d active but health error=%v", i, healthErr)
			}
		} else {
			last = fmt.Sprintf("leader census not ready: statuses=%v unreachable=%v", census.statuses, census.unreachable)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no active Meta leader: last=%s ctx=%v", last, ctx.Err())
	return metaRuntimeLeader{}
}

func waitMetaRuntimeRestartLog(t *testing.T, ctx context.Context, process *metaRestartProcess, path string, snapshot clustermeta.SnapshotCreateResult) {
	t.Helper()
	want := fmt.Sprintf("compactfs Meta runtime snapshot restart attempt=1 generation=%d index=%d term=%d progress=true",
		snapshot.Generation, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm)
	wantBase := fmt.Sprintf("compactfs Meta Authority snapshot base installed generation=%d index=%d backup=",
		snapshot.Generation, snapshot.LastIncludedIndex)
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if process.hasExited() {
			body, _ := os.ReadFile(path)
			t.Fatalf("runtime InstallSnapshot Meta exited instead of re-entering Run: %v\n%s", process.exitError(), body)
		}
		body, err := os.ReadFile(path)
		if err == nil {
			if bytes.Contains(body, []byte(want)) && bytes.Contains(body, []byte(wantBase)) {
				if bytes.Contains(body, []byte("attempt=2")) {
					t.Fatalf("runtime InstallSnapshot entered an unexpected second restart:\n%s", body)
				}
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	body, _ := os.ReadFile(path)
	t.Fatalf("runtime InstallSnapshot did not log %q and %q; log follows:\n%s", want, wantBase, body)
}

func waitMetaRuntimeFollowerApplied(t *testing.T, ctx context.Context, endpoint string, process *metaRestartProcess, want clustermeta.Status, client *http.Client) clustermeta.Status {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last clustermeta.Status
	var lastErr error
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if process.hasExited() {
			t.Fatalf("runtime-restarted follower exited before catching up: %v; log=%s",
				process.exitError(), filepath.Join(process.root, process.name+".log"))
		}
		status, err := readMetaRuntimeStatus(ctx, endpoint, client)
		if err != nil {
			lastErr = err
		} else {
			last, lastErr = status, nil
			// The durable applied journal can already match from local state
			// after a SIGKILL, so require an actual leadership binding too: a
			// caught-up follower records the leader that sent the accepted
			// AppendEntries. This keeps the helper from declaring a rejoin
			// before the restarted member has contacted the leader at all.
			if status.Ready && !status.Pending && status.LeaderID == want.NodeID && status.Last >= want.Last && status.Applied >= want.Applied &&
				metaRuntimeDomainApplied(status, want) {
				return status
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("runtime-restarted follower did not catch up to %+v: last=%+v err=%v ctx=%v", want, last, lastErr, ctx.Err())
	return clustermeta.Status{}
}

func metaRuntimeDomainApplied(got, want clustermeta.Status) bool {
	for domain, sequence := range want.DomainApplied {
		if got.DomainApplied[domain] < sequence {
			return false
		}
	}
	return true
}

type metaRuntimeInstalledSnapshot struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	SHA256            string
	Bytes             int
}

func inspectMetaRuntimeSnapshot(path string) (metaRuntimeInstalledSnapshot, error) {
	body, err := os.ReadFile(path)
	if err != nil {
		return metaRuntimeInstalledSnapshot{}, err
	}
	if len(body) < 12 || string(body[:8]) != "CPFSRSN1" {
		return metaRuntimeInstalledSnapshot{}, errors.New("installed Raft snapshot magic mismatch")
	}
	headerLength := binary.BigEndian.Uint32(body[8:12])
	if headerLength == 0 || int(headerLength) > len(body)-12 {
		return metaRuntimeInstalledSnapshot{}, errors.New("installed Raft snapshot header length invalid")
	}
	var header struct {
		Generation        uint64 `json:"generation"`
		LastIncludedIndex uint64 `json:"last_included_index"`
		LastIncludedTerm  uint64 `json:"last_included_term"`
		PayloadLength     int64  `json:"payload_length"`
	}
	if err := json.Unmarshal(body[12:12+int(headerLength)], &header); err != nil {
		return metaRuntimeInstalledSnapshot{}, err
	}
	if header.PayloadLength < 0 || header.PayloadLength != int64(len(body)-12-int(headerLength)) {
		return metaRuntimeInstalledSnapshot{}, errors.New("installed Raft snapshot payload length mismatch")
	}
	payload := body[12+int(headerLength):]
	digest := sha256.Sum256(payload)
	return metaRuntimeInstalledSnapshot{
		Generation: header.Generation, LastIncludedIndex: header.LastIncludedIndex,
		LastIncludedTerm: header.LastIncludedTerm,
		SHA256:           hex.EncodeToString(digest[:]), Bytes: len(payload),
	}, nil
}

// hasExited and exitError expose the existing locked process state to this test's
// polling helpers without duplicating the child-lifecycle mutex.
func (p *metaRestartProcess) hasExited() bool {
	exited, _ := p.exitState()
	return exited
}

func (p *metaRestartProcess) exitError() error {
	_, err := p.exitState()
	return err
}
