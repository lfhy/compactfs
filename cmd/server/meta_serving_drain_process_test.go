//go:build linux

package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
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

// TestMetaServingDrainExternalProcessLifecycle runs the real product binary as
// three Meta and three Data processes. It begins a drain on the serving leader,
// verifies the applied record closes publication, SIGKILLs and restarts that
// member from the same roots, makes the restarted member leader while the drain
// is still active, proves health stays 503, reads the exact record through a
// replacement, ends it through the product CLI, and proves the original member
// republishes and serves a new write. This is same-host multi-process evidence,
// not an external power-loss or cross-host qualification.
func TestMetaServingDrainExternalProcessLifecycle(t *testing.T) {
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
	root, err := os.MkdirTemp(workRoot, "compactfs-serving-drain-processes-")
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
			t.Logf("retained serving-drain artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove serving-drain artifacts: %v", err)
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
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return address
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
	initResult := runMetaRestartCLI(t, ctx, root, temp, "drain-init", binary,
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
	baseline := metaRestartPayload("serving drain baseline", 64<<10)
	client := dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "drain-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "drain-baseline.bin", baseline)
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

	begin := runDrainCLI("drain-begin", "begin", metaURLs[leader.index])
	if begin.Drain == nil {
		t.Fatal("serving drain begin returned no record")
	}
	drain := *begin.Drain
	if drain.NodeID != leader.status.NodeID || drain.ID == "" || drain.Epoch == 0 || len(drain.Evidence) == 0 {
		t.Fatalf("unexpected drain record: %+v leader=%+v", drain, leader.status)
	}
	var proof clusterfs.QuiesceProof
	if err := json.Unmarshal(drain.Evidence, &proof); err != nil {
		t.Fatalf("decode drain evidence: %v", err)
	}
	if proof.Version != clusterfs.QuiesceProofVersion || proof.ClusterID != leader.status.ClusterID ||
		proof.NodeID == "" || len(proof.Namespaces) == 0 {
		t.Fatalf("drain evidence does not bind the leader barrier: %+v", proof)
	}
	t.Logf("serving leader meta-%d drained id=%s epoch=%d namespaces=%d", leader.index+1, drain.ID, drain.Epoch, len(proof.Namespaces))

	blocked, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: metaURLs[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
	})
	if err != nil {
		t.Logf("client admission refused after drain: %v", err)
	} else {
		file, createErr := blocked.CreateData(ctx, 1, "drain-blocked-before-restart.bin", 0)
		if createErr == nil {
			_ = file.Close(ctx)
			_ = blocked.Close()
			t.Fatal("publication succeeded after the serving drain was applied")
		}
		t.Logf("publication refused after drain: %v", createErr)
		if err := blocked.Close(); err != nil {
			t.Fatal(err)
		}
	}

	old := leader.index
	metaProcesses[old].killNine(t)
	replacement := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, old)
	t.Logf("replacement serving leader meta-%d term=%d while the old member is stopped", replacement.index+1, replacement.status.Term)
	metaProcesses[old] = start(fmt.Sprintf("meta-%d-restarted", old+1), metaArgs[old]...)
	want := replacement.status
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[replacement.index], clientHTTP); err == nil {
		want = current
	}
	rejoined := waitMetaRuntimeFollowerApplied(t, ctx, metaURLs[old], metaProcesses[old], want, clientHTTP)
	if status := drainStatus(metaURLs[old]); len(status.Drains) != 1 || status.Drains[0].ID != drain.ID || status.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("restarted member did not retain the applied drain: %+v", status.Drains)
	}
	listed := runDrainCLI("drain-status-replacement", "status", metaURLs[replacement.index])
	if len(listed.Drains) != 1 || listed.Drains[0].NodeID != drain.NodeID || listed.Drains[0].ID != drain.ID || listed.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("replacement did not observe the exact drain: %+v", listed.Drains)
	}
	t.Logf("restarted meta-%d caught up at last=%d applied=%d and retained drain through replacement meta-%d", old+1, rejoined.Last, rejoined.Applied, replacement.index+1)

	// The applied journal watermark can already match from the restarted
	// member's own durable state, so it alone does not prove the member ever
	// rejoined the new leader's term. Commit one new journal entry through the
	// replacement and wait for the restarted member to apply it before removing
	// the leader. Otherwise the only eligible campaigner can remain behind the
	// term-2 tail held by the priority-0 voter; that voter may vote but never
	// campaigns, so the group would correctly refuse to elect a stale candidate
	// and would have no leader to replicate the missing tail from.
	rejoinPayload := metaRestartPayload("serving drain rejoin", 64<<10)
	rejoinClient := dial(metaURLs[replacement.index])
	writeMetaRestartFile(t, ctx, rejoinClient, "drain-rejoin.bin", rejoinPayload)
	readMetaRestartFile(t, ctx, rejoinClient, "drain-rejoin.bin", rejoinPayload)
	if err := rejoinClient.Close(); err != nil {
		t.Fatal(err)
	}
	advanced := replacement.status
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[replacement.index], clientHTTP); err == nil {
		advanced = current
	}
	if advanced.Applied <= rejoined.Applied {
		t.Fatalf("replacement journal did not advance: rejoined=%d advanced=%d", rejoined.Applied, advanced.Applied)
	}
	caughtUp := waitMetaRuntimeFollowerApplied(t, ctx, metaURLs[old], metaProcesses[old], advanced, clientHTTP)
	t.Logf("restarted meta-%d applied the new replacement journal entry last=%d applied=%d term=%d leader=%s", old+1, caughtUp.Last, caughtUp.Applied, caughtUp.Term, caughtUp.LeaderID)

	// Remove the replacement so the restarted, drained member must lead the
	// remaining quorum. Its Authority generation can be Active while Files must
	// stay unpublished; health 503 is the product refusal, not an election gap.
	metaProcesses[replacement.index].killNine(t)
	deadline := time.Now().Add(30 * time.Second)
	var drainedLeader cm.Status
	third := 3 - old - replacement.index
	lastDiagnostic := time.Time{}
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if metaProcesses[old].hasExited() {
			t.Fatalf("restarted member exited while waiting for fenced leadership: %v", metaProcesses[old].exitError())
		}
		if time.Since(lastDiagnostic) >= time.Second {
			oldStatus, oldErr := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
			thirdStatus, thirdErr := readMetaRuntimeStatus(ctx, metaURLs[third], clientHTTP)
			t.Logf("post-replacement leadership wait: meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v; meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v",
				old+1, oldStatus.Role, oldStatus.Term, oldStatus.LeaderID, oldStatus.Active, oldStatus.Ready, oldStatus.Applied, oldErr,
				third+1, thirdStatus.Role, thirdStatus.Term, thirdStatus.LeaderID, thirdStatus.Active, thirdStatus.Ready, thirdStatus.Applied, thirdErr)
			lastDiagnostic = time.Now()
		}
		status, err := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
		if err == nil && status.NodeID == drain.NodeID && status.Role == cm.Leader && status.Term > caughtUp.Term {
			drainedLeader = status
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if drainedLeader.NodeID != drain.NodeID {
		t.Fatalf("restarted drained member did not become leader: %+v ctx=%v", drainedLeader, ctx.Err())
	}
	healthResponse, err := clientHTTP.Get(metaURLs[old] + "/healthz")
	if err != nil {
		t.Fatalf("drained leader health request: %v", err)
	}
	healthBody, _ := io.ReadAll(io.LimitReader(healthResponse.Body, 4<<10))
	_ = healthResponse.Body.Close()
	if healthResponse.StatusCode == http.StatusOK {
		t.Fatalf("drained leader republished Files: health=%d body=%s", healthResponse.StatusCode, healthBody)
	}
	t.Logf("drained leader meta-%d term=%d activation=%d stayed unpublished: health=%d %s", old+1, drainedLeader.Term, drainedLeader.Activation, healthResponse.StatusCode, strings.TrimSpace(string(healthBody)))

	end := runDrainCLI("drain-end", "end", metaURLs[old],
		"--node-id", drain.NodeID, "--id", drain.ID, "--epoch", fmt.Sprint(drain.Epoch))
	if len(end.Drains) != 0 {
		t.Fatalf("exact End left active drains: %+v", end.Drains)
	}
	waitMetaRestartProcessHealth(t, ctx, metaURLs[old], metaProcesses[old])
	after := metaRestartPayload("serving drain after exact end", 64<<10)
	client = dial(metaURLs[old])
	writeMetaRestartFile(t, ctx, client, "drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "drain-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "drain-rejoin.bin", rejoinPayload)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("exact End reactivated meta-%d and a new write/read succeeded at term=%d", old+1, drainedLeader.Term)
}
