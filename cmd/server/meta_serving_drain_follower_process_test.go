//go:build linux

package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaServingDrainFollowerExternalProcessLifecycle proves the follower
// pre-serving lane with real product processes. It records an exact healthy
// follower, shows the serving leader remains writable, removes the third Meta
// relay so the leader needs the drained follower to acknowledge a new commit,
// restores quorum, kills the leader, and requires the drained follower to win
// without publishing Files. An exact End then reactivates it and serves new
// writes plus all pre-drain/commit evidence. This is same-host multi-process
// evidence, not cross-host, physical power loss, or a 24-hour qualification.
func TestMetaServingDrainFollowerExternalProcessLifecycle(t *testing.T) {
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
		t.Fatalf("stat product binary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	workRoot := os.Getenv("CPFS_META_RESTART_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-follower-drain-processes-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].terminate(t)
		}
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
		}
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if t.Failed() || keep {
			t.Logf("retained follower-drain artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove follower-drain artifacts: %v", err)
		}
	})
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		process := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, process)
		return process
	}
	reserve := func() string {
		t.Helper()
		return backupFreeAddress(t)
	}

	metaInternal := []string{reserve(), reserve(), reserve()}
	dataInternal := []string{reserve(), reserve(), reserve()}
	gatewayInternal := reserve()
	metaRelays := make([]*metaPartitionRelay, 3)
	metaAddresses := make([]string, 3)
	metaURLs := make([]string, 3)
	for i, backend := range metaInternal {
		metaRelays[i] = newMetaPartitionRelay(t, backend)
		relays = append(relays, metaRelays[i])
		metaAddresses[i] = metaRelays[i].Address()
		metaURLs[i] = "http://" + metaAddresses[i]
	}
	dataRelays := make([]*metaPartitionRelay, 3)
	dataURLs := make([]string, 3)
	for i, backend := range dataInternal {
		dataRelays[i] = newMetaPartitionRelay(t, backend)
		relays = append(relays, dataRelays[i])
		dataURLs[i] = "http://" + dataRelays[i].Address()
	}
	gatewayURL := "http://" + gatewayInternal

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 3)
	for i := range specs {
		priority := 100 - i*40
		if i == 2 {
			priority = 0
		}
		specs[i] = fmt.Sprintf("meta-%d@%s@1@%d", i+1, metaURLs[i], priority)
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "follower-drain-init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", metaURLs[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	admin := load("admin")
	identity := load("client")
	adminPath := filepath.Join(credentials, "admin.json")

	metaArgs := make([][]string, 3)
	metaProcesses := make([]*metaRestartProcess, 3)
	for i := range metaProcesses {
		name := fmt.Sprintf("meta-%d", i+1)
		state := filepath.Join(root, name)
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaInternal[i], "--advertise", metaURLs[i],
			"--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false",
			"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
			"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL,
		}
		metaProcesses[i] = start(name, metaArgs[i]...)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name,
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataInternal[i], "--advertise", dataURLs[i],
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", metaURLs[0])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataInternal[i], dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	t.Logf("initial serving leader meta-%d node=%s term=%d activation=%d", leader.index+1, leader.status.NodeID, leader.status.Term, leader.status.Activation)

	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
			AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
		})
		if err != nil {
			t.Fatalf("dial client through %s: %v", endpoint, err)
		}
		return client
	}
	baseline := metaRestartPayload("follower drain baseline", 64<<10)
	client := dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "follower-drain-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "follower-drain-baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	adminRPC := func(endpoint string) *cluster.RPCClient {
		t.Helper()
		rpc, err := cluster.DialRPC(ctx, endpoint+"/v1/control", admin.RPCConfig())
		if err != nil {
			t.Fatalf("dial admin control %s: %v", endpoint, err)
		}
		return rpc
	}
	drainStatus := func(endpoint string) cm.ServingDrainAdminResult {
		t.Helper()
		rpc := adminRPC(endpoint)
		defer rpc.Close()
		var result cm.ServingDrainAdminResult
		callCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		if err := rpc.Call(callCtx, cm.MethodServingDrainStatus, struct{}{}, &result); err != nil {
			t.Fatalf("serving drain status %s: %v", endpoint, err)
		}
		return result
	}
	runDrainCLI := func(label, action string, endpoint string, extra ...string) cm.ServingDrainAdminResult {
		t.Helper()
		args := []string{"server", "drain", action, "-c", emptyConfig, "--cluster-config", adminPath, "--server", endpoint, "--timeout", "30s"}
		args = append(args, extra...)
		result := runMetaRestartCLI(t, ctx, root, temp, label, binary, args...)
		var output cm.ServingDrainAdminResult
		if err := json.Unmarshal(result.stdout, &output); err != nil {
			t.Fatalf("%s CLI output is not canonical JSON: %v\n%s", label, err, result.stdout)
		}
		return output
	}

	target := 0
	if leader.index == 0 {
		target = 1
	}
	third := 3 - leader.index - target
	leaderStatus := leader.status
	targetStatus := waitMetaRuntimeFollowerApplied(t, ctx, metaURLs[target], metaProcesses[target], leaderStatus, clientHTTP)
	if targetStatus.Role != cm.Follower || targetStatus.NodeID == leaderStatus.NodeID {
		t.Fatalf("target meta-%d is not a distinct follower: %+v leader=%+v", target+1, targetStatus, leaderStatus)
	}
	begin := runDrainCLI("follower-drain-begin", "begin", metaURLs[target],
		"--expect-node", targetStatus.NodeID)
	if begin.Drain == nil {
		t.Fatal("follower serving drain begin returned no record")
	}
	drain := *begin.Drain
	if drain.NodeID != targetStatus.NodeID || drain.ID == "" || drain.Epoch == 0 ||
		drain.Version != 2 || drain.Phase != "preserving" || len(drain.Evidence) != 0 {
		t.Fatalf("unexpected follower drain: %+v target=%+v", drain, targetStatus)
	}
	if drain.Term != targetStatus.Term || drain.Incarnation != targetStatus.Incarnation ||
		drain.ConsensusEpoch != targetStatus.Epoch || drain.Applied != targetStatus.Applied ||
		drain.HeadHash != targetStatus.HeadHash {
		t.Fatalf("follower drain does not bind the target cut: drain=%+v target=%+v", drain, targetStatus)
	}
	if listed := drainStatus(metaURLs[leader.index]); len(listed.Drains) != 1 || listed.Drains[0].NodeID != targetStatus.NodeID {
		t.Fatalf("leader view after follower drain=%+v", listed.Drains)
	}

	unaffected := metaRestartPayload("leader remains writable after follower drain", 64<<10)
	client = dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "follower-drain-leader-writable.bin", unaffected)
	readMetaRestartFile(t, ctx, client, "follower-drain-leader-writable.bin", unaffected)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if drains := drainStatus(metaURLs[leader.index]).Drains; len(drains) != 1 || drains[0].NodeID == leaderStatus.NodeID {
		t.Fatalf("serving leader was drained while targeting follower: %+v", drains)
	}
	t.Logf("meta-%d follower drained id=%s epoch=%d phase=%s; leader meta-%d stayed writable", target+1, drain.ID, drain.Epoch, drain.Phase, leader.index+1)

	// Isolate the third Meta at its relay. The leader now needs the drained
	// follower's acknowledgement to commit a new Authority/journal entry. A
	// drain is a serving exclusion, not a voting or replication exclusion.
	metaRelays[third].SetBlocked(true)
	if err := metaRelays[third].WaitBlockedTraffic(5 * time.Second); err != nil {
		t.Fatalf("wait for third Meta isolation: %v", err)
	}
	quorumPayload := metaRestartPayload("drained follower acknowledges quorum write", 64<<10)
	client = dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "follower-drain-quorum.bin", quorumPayload)
	readMetaRestartFile(t, ctx, client, "follower-drain-quorum.bin", quorumPayload)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	advancedLeader := leaderStatus
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[leader.index], clientHTTP); err == nil {
		advancedLeader = current
	}
	if advancedLeader.Applied <= leaderStatus.Applied {
		t.Fatalf("quorum write did not advance leader journal: before=%d after=%d", leaderStatus.Applied, advancedLeader.Applied)
	}
	waitMetaRuntimeProcessApplied(t, ctx, metaURLs[target], metaProcesses[target], advancedLeader, clientHTTP)
	if status := drainStatus(metaURLs[target]); len(status.Drains) != 1 || status.Drains[0].ID != drain.ID {
		t.Fatalf("drained follower lost its exact record while voting: %+v", status.Drains)
	}
	metaRelays[third].SetBlocked(false)
	waitMetaRuntimeFollowerApplied(t, ctx, metaURLs[third], metaProcesses[third], advancedLeader, clientHTTP)
	t.Logf("drained follower meta-%d acknowledged quorum write through applied=%d", target+1, advancedLeader.Applied)

	metaProcesses[leader.index].killNine(t)
	deadline := time.Now().Add(30 * time.Second)
	var drainedLeader cm.Status
	lastDiagnostic := time.Time{}
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if metaProcesses[target].hasExited() {
			t.Fatalf("drained follower exited while waiting for leadership: %v", metaProcesses[target].exitError())
		}
		if time.Since(lastDiagnostic) >= time.Second {
			targetCurrent, targetErr := readMetaRuntimeStatus(ctx, metaURLs[target], clientHTTP)
			thirdCurrent, thirdErr := readMetaRuntimeStatus(ctx, metaURLs[third], clientHTTP)
			t.Logf("post-leader-kill wait: meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v; meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v",
				target+1, targetCurrent.Role, targetCurrent.Term, targetCurrent.LeaderID, targetCurrent.Active, targetCurrent.Ready, targetCurrent.Applied, targetErr,
				third+1, thirdCurrent.Role, thirdCurrent.Term, thirdCurrent.LeaderID, thirdCurrent.Active, thirdCurrent.Ready, thirdCurrent.Applied, thirdErr)
			lastDiagnostic = time.Now()
		}
		status, err := readMetaRuntimeStatus(ctx, metaURLs[target], clientHTTP)
		if err == nil && status.NodeID == drain.NodeID && status.Role == cm.Leader && status.Term > advancedLeader.Term {
			drainedLeader = status
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if drainedLeader.NodeID != drain.NodeID {
		t.Fatalf("drained follower did not become leader: %+v ctx=%v", drainedLeader, ctx.Err())
	}
	healthResponse, err := clientHTTP.Get(metaURLs[target] + "/healthz")
	if err != nil {
		t.Fatalf("drained leader health request: %v", err)
	}
	healthBody, _ := io.ReadAll(io.LimitReader(healthResponse.Body, 4<<10))
	_ = healthResponse.Body.Close()
	if healthResponse.StatusCode == http.StatusOK {
		t.Fatalf("drained follower republished Files as leader: health=%d body=%s", healthResponse.StatusCode, healthBody)
	}
	blocked, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: metaURLs[target], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
	})
	if err != nil {
		t.Logf("client admission refused by drained leader: %v", err)
	} else {
		file, createErr := blocked.CreateData(ctx, 1, "follower-drain-blocked-as-leader.bin", 0)
		if createErr == nil {
			_ = file.Close(ctx)
			_ = blocked.Close()
			t.Fatal("publication succeeded after the drained follower became leader")
		}
		t.Logf("publication refused by drained leader: %v", createErr)
		if err := blocked.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("drained follower meta-%d won term=%d activation=%d and stayed unpublished: health=%d %s",
		target+1, drainedLeader.Term, drainedLeader.Activation, healthResponse.StatusCode, strings.TrimSpace(string(healthBody)))

	end := runDrainCLI("follower-drain-end", "end", metaURLs[target],
		"--node-id", drain.NodeID, "--id", drain.ID, "--epoch", fmt.Sprint(drain.Epoch))
	if len(end.Drains) != 0 {
		t.Fatalf("exact follower End left active drains: %+v", end.Drains)
	}
	waitMetaRestartProcessHealth(t, ctx, metaURLs[target], metaProcesses[target])
	after := metaRestartPayload("serving after follower exact end", 64<<10)
	client = dial(metaURLs[target])
	writeMetaRestartFile(t, ctx, client, "follower-drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "follower-drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "follower-drain-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "follower-drain-leader-writable.bin", unaffected)
	readMetaRestartFile(t, ctx, client, "follower-drain-quorum.bin", quorumPayload)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("exact End reactivated drained follower meta-%d at term=%d and all writes read back", target+1, drainedLeader.Term)
}
