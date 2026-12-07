//go:build linux

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaRuntimeSnapshotNetworkIsolationRealProcess keeps every Meta process
// alive while an owned TCP relay drops all traffic for one member. The lead
// member creates an applied snapshot and committed tail beyond that member,
// then restores the relay. The stale member must receive the durable snapshot,
// perform the controlled MetaServer.Run restart, catch up, and later survive
// isolation of the old leader without overwriting the replacement leader's
// committed namespace.
func TestMetaRuntimeSnapshotNetworkIsolationRealProcess(t *testing.T) {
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
	root, err := os.MkdirTemp(workRoot, "compactfs-meta-network-partition-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keepArtifacts := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	t.Logf("Meta network partition artifacts: %s", root)

	started := time.Now()
	report := map[string]any{
		"binary":             binary,
		"binary_bytes":       binaryInfo.Size(),
		"binary_sha256":      binaryDigest,
		"topology":           "one host, loopback TCP, 3 Meta voters + 3 Data + owned per-Meta TCP relays",
		"fault":              "owned relay drops all traffic to one live follower; later the old leader is SIGSTOP-paused while a replacement quorum commits",
		"partition_scope":    "one Meta's advertised endpoint is a test-owned TCP relay; dropping it isolates all inbound and outbound connections while the process and databases remain alive",
		"sync_boundary":      "client Sync(ctx, true) before snapshot and after gap/tail/replacement-leader writes",
		"isolated_from_user": true,
	}
	var reportMu sync.Mutex
	setReport := func(key string, value any) {
		reportMu.Lock()
		report[key] = value
		reportMu.Unlock()
	}
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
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
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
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
			t.Logf("retained Meta network partition artifacts: %s", root)
			return
		}
		if removeErr := os.RemoveAll(root); removeErr != nil {
			t.Errorf("remove successful isolated artifacts: %v", removeErr)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()

	// Reserve internal listener addresses. Each relay then owns its external
	// advertised address for the lifetime of the test.
	internal := make([]string, 7)
	for i := range internal {
		listener, listenErr := net.Listen("tcp", "127.0.0.1:0")
		if listenErr != nil {
			t.Fatal(listenErr)
		}
		internal[i] = listener.Addr().String()
		if closeErr := listener.Close(); closeErr != nil {
			t.Fatalf("close internal address reservation: %v", closeErr)
		}
	}
	metaInternal := internal[:3]
	dataAddresses := internal[3:6]
	gatewayURL := "http://" + internal[6]
	metaRelays := make([]*metaPartitionRelay, 3)
	metaAddresses := make([]string, 3)
	for i, backend := range metaInternal {
		metaRelays[i] = newMetaPartitionRelay(t, backend)
		relays = append(relays, metaRelays[i])
		metaAddresses[i] = metaRelays[i].Address()
	}
	metaURLs := make([]string, 3)
	for i, address := range metaAddresses {
		metaURLs[i] = "http://" + address
	}
	setReport("relay_endpoints", map[string]any{"external": metaURLs, "internal": metaInternal})
	setReport("isolated_gateway_endpoint", gatewayURL)

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaURLs))
	for i, endpoint := range metaURLs {
		priority := 100 - i*20
		if i == 2 {
			priority = 0
		}
		specs = append(specs, fmt.Sprintf("meta-%d@%s@1@%d", i+1, endpoint, priority))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials,
		"--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", metaURLs[0], "--meta-raft-members", strings.Join(specs, ","))
	setReport("init_output", strings.TrimSpace(string(initResult.stdout)))
	t.Logf("server init through owned relay: %s", strings.TrimSpace(string(initResult.stdout)))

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
			"--listen", metaInternal[i], "--advertise", metaURLs[i],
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
	for i := range metaProcesses {
		metaProcesses[i] = start(fmt.Sprintf("meta-%d", i+1), metaArgs[i]...)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("data-%d", i+1)
		address := dataAddresses[i]
		dataProcesses[i] = start(id, "server", "data", "-c", emptyConfig,
			"--cluster-config", filepath.Join(credentials, id+".json"),
			"--listen", address, "--advertise", "http://"+address,
			"--directory", filepath.Join(root, id), "--heartbeat", "100ms",
			"--request-timeout", "30s", "--meta-server", metaURLs[0])
	}
	for i, address := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+address, dataProcesses[i])
	}
	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		identity := load("client")
		deadline := time.Now().Add(20 * time.Second)
		var last error
		for time.Now().Before(deadline) && ctx.Err() == nil {
			dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
			client, dialErr := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
				Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
				ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
				AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
			})
			stop()
			if dialErr == nil {
				return client
			}
			last = dialErr
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("dial client through %s: %v ctx=%v", endpoint, last, ctx.Err())
		return nil
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if leader.index == 2 {
		t.Fatalf("priority-0 Meta became initial leader: %+v", leader.status)
	}
	setReport("initial_leader", leader.status)
	leaderURL := metaURLs[leader.index]
	t.Logf("initial leader meta-%d term=%d", leader.index+1, leader.status.Term)

	baseline := metaRestartPayload("baseline before network partition", 1<<18)
	client := dial(leaderURL)
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	followerIndex := 0
	if leader.index == 0 {
		followerIndex = 1
	}
	followerURL := metaURLs[followerIndex]
	metaRelays[followerIndex].SetBlocked(true)
	waitMetaRestartUnreachable(t, ctx, followerURL, clientHTTP)
	if exited, exitErr := metaProcesses[followerIndex].exitState(); exited {
		t.Fatalf("isolated follower process exited while only its relay was blocked: %v", exitErr)
	}
	setReport("isolated_follower", map[string]any{
		"index": followerIndex, "pid": metaProcesses[followerIndex].cmd.Process.Pid,
		"node_id": metaConfigs[followerIndex].ReplicaID, "process_exited": false,
	})
	t.Logf("relay isolation active for live meta-%d pid=%d", followerIndex+1, metaProcesses[followerIndex].cmd.Process.Pid)

	gap := metaRestartPayload("namespace entry omitted from isolated follower", 1<<17)
	client = dial(leaderURL)
	writeMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	snapshotResult := runMetaRestartCLI(t, ctx, root, temp, "snapshot-create", binary,
		"server", "snapshot", "create", "-c", emptyConfig,
		"--cluster-config", filepath.Join(credentials, "admin.json"),
		"--server", leaderURL, "--timeout", "1m")
	var snapshot clustermeta.SnapshotCreateResult
	if err := json.Unmarshal(snapshotResult.stdout, &snapshot); err != nil {
		t.Fatalf("decode snapshot response %q: %v", snapshotResult.stdout, err)
	}
	if snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 || snapshot.Bytes <= 0 || len(snapshot.SHA256) != 64 {
		t.Fatalf("invalid admin snapshot: %+v", snapshot)
	}
	tail := metaRestartPayload("tail after isolated-follower snapshot", 1<<16)
	client = dial(leaderURL)
	writeMetaRestartFile(t, ctx, client, "tail.bin", tail)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	tailStatus, err := readMetaRuntimeStatus(ctx, leaderURL, clientHTTP)
	if err != nil {
		t.Fatalf("read leader status after tail: %v", err)
	}
	if tailStatus.Last <= snapshot.LastIncludedIndex || tailStatus.Applied <= snapshot.LastIncludedIndex {
		t.Fatalf("tail was not applied beyond isolated snapshot: snapshot=%+v leader=%+v", snapshot, tailStatus)
	}
	setReport("snapshot", snapshot)
	setReport("tail_status", tailStatus)
	t.Logf("snapshot index=%d tail applied=%d while follower process remained isolated", snapshot.LastIncludedIndex, tailStatus.Applied)

	metaRelays[followerIndex].SetBlocked(false)
	waitMetaRuntimeRestartLog(t, ctx, metaProcesses[followerIndex],
		filepath.Join(root, fmt.Sprintf("meta-%d.log", followerIndex+1)), snapshot)
	followerStatus := waitMetaRuntimeFollowerApplied(t, ctx, followerURL, metaProcesses[followerIndex], tailStatus, clientHTTP)
	if exited, exitErr := metaProcesses[followerIndex].exitState(); exited {
		t.Fatalf("isolated follower exited instead of restarting in-process: %v", exitErr)
	}
	if err := metaRelays[followerIndex].WaitTraffic(5 * time.Second); err != nil {
		t.Fatalf("relay did not transport post-restore traffic: %v", err)
	}
	installedPath := filepath.Join(root, fmt.Sprintf("meta-%d", followerIndex+1), "authority", "raft", "weighted-raft.snapshot")
	installed, err := inspectMetaRuntimeSnapshot(installedPath)
	if err != nil {
		t.Fatalf("inspect installed network snapshot: %v", err)
	}
	if installed.Generation != snapshot.Generation || installed.LastIncludedIndex != snapshot.LastIncludedIndex ||
		installed.LastIncludedTerm != snapshot.LastIncludedTerm || int64(installed.Bytes) != snapshot.Bytes || installed.SHA256 != snapshot.SHA256 {
		t.Fatalf("network-installed snapshot differs: installed=%+v admin=%+v", installed, snapshot)
	}
	followerState := filepath.Join(root, fmt.Sprintf("meta-%d", followerIndex+1))
	if backups, globErr := filepath.Glob(filepath.Join(followerState, "authority", ".authority.db.backup-*")); globErr != nil {
		t.Fatal(globErr)
	} else if len(backups) == 0 {
		t.Fatal("network restart did not retain the replaced Authority journal")
	}
	for _, native := range []string{"namespace.db", "placement.db"} {
		if backups := snapshotBackupPaths(t, filepath.Join(followerState, native)); len(backups) == 0 {
			t.Fatalf("network restart did not retain the replaced %s target", native)
		}
	}
	setReport("recovered_follower", map[string]any{
		"index": followerIndex, "pid": metaProcesses[followerIndex].cmd.Process.Pid,
		"snapshot": installed, "applied": followerStatus.Applied,
	})
	t.Logf("network-isolated follower restarted in-process, installed exact snapshot, and caught up")

	// Pause the old leader's entire process. Unlike the follower case above, a
	// one-endpoint relay cannot isolate a leader bidirectionally: its outbound
	// heartbeats still reach followers through their relays. SIGSTOP stops both
	// directions without destroying any durable state and lets the other two
	// voters elect a replacement.
	oldLeaderIndex := leader.index
	oldLeader := metaProcesses[oldLeaderIndex]
	oldLeaderStatus, err := readMetaRuntimeStatus(ctx, leaderURL, clientHTTP)
	if err != nil {
		t.Fatalf("read pre-pause old leader status: %v", err)
	}
	if !oldLeaderStatus.Active || !oldLeaderStatus.Ready || oldLeaderStatus.Role != clustermeta.Leader || oldLeaderStatus.Pending {
		t.Fatalf("old leader is not active before pause: %+v", oldLeaderStatus)
	}
	if !oldLeader.ownsPID() {
		t.Fatalf("refusing to pause unowned old leader pid=%d", oldLeader.cmd.Process.Pid)
	}
	if err := syscall.Kill(oldLeader.cmd.Process.Pid, syscall.SIGSTOP); err != nil {
		t.Fatalf("pause old leader pid=%d: %v", oldLeader.cmd.Process.Pid, err)
	}
	paused := true
	t.Cleanup(func() {
		if paused && oldLeader.ownsPID() {
			_ = syscall.Kill(oldLeader.cmd.Process.Pid, syscall.SIGCONT)
		}
	})
	newLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, oldLeaderIndex)
	if newLeader.index != followerIndex {
		t.Fatalf("replacement leader index=%d want recovered follower=%d", newLeader.index, followerIndex)
	}
	if newLeader.status.Term <= oldLeaderStatus.Term {
		t.Fatalf("replacement leader term=%d did not advance beyond old leader term=%d", newLeader.status.Term, oldLeaderStatus.Term)
	}
	newLeaderURL := metaURLs[newLeader.index]
	replacement := metaRestartPayload("replacement leader commit during old-leader isolation", 2<<17)
	client = dial(newLeaderURL)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	writeMetaRestartFile(t, ctx, client, "replacement.bin", replacement)
	readMetaRestartFile(t, ctx, client, "replacement.bin", replacement)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	replacementStatus, err := readMetaRuntimeStatus(ctx, newLeaderURL, clientHTTP)
	if err != nil {
		t.Fatalf("read replacement leader status: %v", err)
	}
	setReport("partition_old_leader", map[string]any{
		"old_index": oldLeaderIndex, "old_pid": metaProcesses[oldLeaderIndex].cmd.Process.Pid,
		"new_index": newLeader.index, "new_pid": metaProcesses[newLeader.index].cmd.Process.Pid,
		"fault": "SIGSTOP live leader process", "old_term": oldLeaderStatus.Term, "new_term": newLeader.status.Term,
		"replacement_applied": replacementStatus.Applied,
	})
	t.Logf("old leader meta-%d paused; replacement meta-%d term=%d committed", oldLeaderIndex+1, newLeader.index+1, newLeader.status.Term)

	if err := syscall.Kill(oldLeader.cmd.Process.Pid, syscall.SIGCONT); err != nil {
		t.Fatalf("resume old leader pid=%d: %v", oldLeader.cmd.Process.Pid, err)
	}
	paused = false
	waitMetaRuntimeProcessApplied(t, ctx, metaURLs[oldLeaderIndex], metaProcesses[oldLeaderIndex], replacementStatus, clientHTTP)
	t.Logf("restored old leader caught up without process restart requirement being bypassed")

	// Remove the replacement leader. The recovered old leader plus the
	// priority-0 voter retain quorum, and the highest-priority surviving member
	// must become leader and serve every committed file exactly.
	metaProcesses[newLeader.index].terminate(t)
	metaProcesses[newLeader.index] = nil
	finalLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, newLeader.index)
	if finalLeader.index != oldLeaderIndex {
		t.Fatalf("final leader index=%d want recovered old leader=%d", finalLeader.index, oldLeaderIndex)
	}
	finalURL := metaURLs[finalLeader.index]
	client = dial(finalURL)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "gap.bin", gap)
	readMetaRestartFile(t, ctx, client, "tail.bin", tail)
	readMetaRestartFile(t, ctx, client, "replacement.bin", replacement)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	setReport("final_leader", finalLeader.status)
	setReport("checks", []string{
		"one live Meta was isolated by an owned TCP relay; its process never exited and later received InstallSnapshot",
		"the isolated follower performed in-process MetaServer.Run restart, installed the exact snapshot SHA-256, and caught up through the tail",
		"the previous leader was paused with SIGSTOP rather than killed; a replacement quorum committed a new file",
		"after SIGCONT the old leader caught up, later became leader, and served baseline/gap/tail/replacement exactly",
	})
	t.Logf("recovered old leader became final leader and served all committed payloads exactly")

	for _, process := range metaProcesses {
		if process != nil {
			process.terminate(t)
		}
	}
	for _, process := range dataProcesses {
		process.terminate(t)
	}
	for _, address := range metaInternal {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	for _, address := range dataAddresses {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	for _, relay := range relays {
		relay.Close()
	}
	for _, address := range metaAddresses {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	setReport("clean_shutdown", "all owned Meta/Data subprocesses and TCP relay listeners closed; product and relay ports were rebindable")
}

func waitMetaRestartUnreachable(t *testing.T, ctx context.Context, endpoint string, client *http.Client) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		response, err := client.Get(endpoint + "/replicaz")
		if err != nil {
			return
		}
		_ = response.Body.Close()
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("isolated endpoint %s remained reachable", endpoint)
}

func waitMetaRuntimeLeaderExcept(t *testing.T, ctx context.Context, addresses []string, processes []*metaRestartProcess, client *http.Client, excluded int) metaRuntimeLeader {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last string
	for time.Now().Before(deadline) && ctx.Err() == nil {
		for i, process := range processes {
			if i == excluded || process == nil {
				continue
			}
			if process.hasExited() {
				t.Fatalf("Meta index=%d exited while waiting for replacement leader: %v", i, process.exitError())
			}
		}
		// The replacement test intentionally drops only the old member's Raft
		// port, so its HTTP /replicaz endpoint can remain reachable with a stale
		// term. Keep that explicitly isolated member in the census record as
		// excluded; the remaining reachable quorum must still be single-leader
		// and term-consistent.
		census := collectMetaRuntimeLeaderCensus(ctx, addresses, processes, client, excluded)
		if len(census.leaders) > 1 {
			t.Fatalf("multiple replacement Meta leaders: statuses=%+v", census.statuses)
		}
		if len(census.leaders) == 1 && metaRuntimeLeaderCensusConsistent(census, true) {
			i := census.leaders[0]
			logMetaRuntimeLeaderCensus(t, census)
			return metaRuntimeLeader{index: i, endpoint: "http://" + addresses[i], status: census.statuses[i]}
		}
		last = fmt.Sprintf("replacement census not ready: statuses=%v unreachable=%v", census.statuses, census.unreachable)
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no replacement Meta leader: last=%s ctx=%v", last, ctx.Err())
	return metaRuntimeLeader{}
}

func waitMetaRuntimeProcessApplied(t *testing.T, ctx context.Context, endpoint string, process *metaRestartProcess, want clustermeta.Status, client *http.Client) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last clustermeta.Status
	var lastErr error
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if process.hasExited() {
			t.Fatalf("Meta pid=%d exited while catching up: %v; log=%s",
				process.cmd.Process.Pid, process.exitError(), filepath.Join(process.root, process.name+".log"))
		}
		status, err := readMetaRuntimeStatus(ctx, endpoint, client)
		if err != nil {
			lastErr = err
		} else {
			last, lastErr = status, nil
			if status.Ready && !status.Pending && status.Last >= want.Last && status.Applied >= want.Applied &&
				metaRuntimeDomainApplied(status, want) {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("Meta did not catch up to %+v: last=%+v err=%v ctx=%v", want, last, lastErr, ctx.Err())
}

// metaPartitionRelay forwards all bytes for one advertised Meta endpoint. It
// owns only its own listener and accepted connections; blocking them is a true
// transport isolation while the product process continues running.
type metaPartitionRelay struct {
	listener net.Listener
	backend  string
	dial     func(string) (net.Conn, error)

	mu              sync.Mutex
	blocked         bool
	closed          bool
	conns           map[net.Conn]struct{}
	accepted        int
	blockedAttempts int
	bytesIn         int64
	bytesOut        int64
	waiters         []chan struct{}
	blockedWaiters  []chan struct{}
}

func newMetaPartitionRelay(t *testing.T, backend string) *metaPartitionRelay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relay := &metaPartitionRelay{listener: listener, backend: backend, conns: make(map[net.Conn]struct{})}
	go relay.acceptLoop()
	return relay
}

func (r *metaPartitionRelay) Address() string { return r.listener.Addr().String() }

func (r *metaPartitionRelay) acceptLoop() {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}
		go r.handle(conn)
	}
}

func (r *metaPartitionRelay) handle(external net.Conn) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = external.Close()
		return
	}
	if r.blocked {
		r.blockedAttempts++
		for _, waiter := range r.blockedWaiters {
			close(waiter)
		}
		r.blockedWaiters = nil
		r.mu.Unlock()
		_ = external.Close()
		return
	}
	dial := r.dial
	r.mu.Unlock()
	if dial == nil {
		dial = func(address string) (net.Conn, error) {
			return net.DialTimeout("tcp", address, time.Second)
		}
	}
	internal, err := dial(r.backend)
	if err != nil {
		_ = external.Close()
		return
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = external.Close()
		_ = internal.Close()
		return
	}
	if r.blocked {
		r.blockedAttempts++
		for _, waiter := range r.blockedWaiters {
			close(waiter)
		}
		r.blockedWaiters = nil
		r.mu.Unlock()
		_ = external.Close()
		_ = internal.Close()
		return
	}
	r.conns[external] = struct{}{}
	r.conns[internal] = struct{}{}
	r.accepted++
	for _, waiter := range r.waiters {
		close(waiter)
	}
	r.waiters = nil
	r.mu.Unlock()

	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			_ = external.Close()
			_ = internal.Close()
			r.mu.Lock()
			delete(r.conns, external)
			delete(r.conns, internal)
			r.mu.Unlock()
		})
	}
	go func() {
		n, _ := io.Copy(external, internal)
		r.mu.Lock()
		r.bytesOut += n
		r.mu.Unlock()
		closeBoth()
	}()
	n, _ := io.Copy(internal, external)
	r.mu.Lock()
	r.bytesIn += n
	r.mu.Unlock()
	closeBoth()
}

func (r *metaPartitionRelay) SetBlocked(blocked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.blocked == blocked {
		return
	}
	r.blocked = blocked
	if blocked {
		for conn := range r.conns {
			_ = conn.Close()
			delete(r.conns, conn)
		}
	} else {
		// Existing connections were closed by the isolation. Reset the traffic
		// counters so WaitTraffic proves new post-restore traffic rather than
		// reusing pre-partition bytes.
		r.accepted, r.blockedAttempts, r.bytesIn, r.bytesOut = 0, 0, 0, 0
	}
}

func (r *metaPartitionRelay) WaitTraffic(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		accepted, bytesIn, bytesOut := r.accepted, r.bytesIn, r.bytesOut
		if accepted > 0 && bytesIn > 0 && bytesOut > 0 {
			r.mu.Unlock()
			return nil
		}
		waiter := make(chan struct{})
		r.waiters = append(r.waiters, waiter)
		r.mu.Unlock()
		select {
		case <-waiter:
		case <-time.After(50 * time.Millisecond):
		}
	}
	return errors.New("no bidirectional relay traffic observed")
}

func (r *metaPartitionRelay) WaitAccepted(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		if r.accepted > 0 {
			r.mu.Unlock()
			return nil
		}
		waiter := make(chan struct{})
		r.waiters = append(r.waiters, waiter)
		r.mu.Unlock()
		select {
		case <-waiter:
		case <-time.After(50 * time.Millisecond):
		}
	}
	return errors.New("no relay connection accepted")
}

func (r *metaPartitionRelay) WaitBlockedTraffic(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		if r.blockedAttempts > 0 {
			r.mu.Unlock()
			return nil
		}
		waiter := make(chan struct{})
		r.blockedWaiters = append(r.blockedWaiters, waiter)
		r.mu.Unlock()
		select {
		case <-waiter:
		case <-time.After(50 * time.Millisecond):
		}
	}
	return errors.New("no blocked relay traffic observed")
}

func (r *metaPartitionRelay) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	_ = r.listener.Close()
	for conn := range r.conns {
		_ = conn.Close()
		delete(r.conns, conn)
	}
	r.mu.Unlock()
}
