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

// TestMetaHashiCorpServingDrainExternalProcessLifecycle runs the real product
// ELF as three HashiCorp Authority Meta and three RF3 Data processes. It proves
// the same serving-drain lifecycle that the weighted engine already publishes:
// begin through the real Files quiesce proof, leader SIGKILL, a same-root
// restart that provably rejoins, a second leader SIGKILL, election of either
// surviving member while the drained member stays unpublished, and exact End
// through the elected leader. When the drained member wins it must reactivate
// and serve; when a standby wins, the test proves the follower's applied
// record is cleared and the elected leader serves new and previous data. This
// is same-host multi-process evidence only; it is not cross-host, power-loss or
// formal performance qualification. With
// CPFS_META_SYSTEMD_SUPERVISOR=1 the same lifecycle runs under real systemd
// transient units, which is an external service supervisor but not a
// Kubernetes/operator production topology.
func TestMetaHashiCorpServingDrainExternalProcessLifecycle(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_DRAIN") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_DRAIN=1 for the HashiCorp serving-drain process gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	var err error
	binary, err = filepath.Abs(binary)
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
	oldBinary := strings.TrimSpace(os.Getenv("CPFS_META_HASHICORP_OLD_BINARY"))
	if oldBinary != "" {
		oldBinary, err = filepath.Abs(oldBinary)
		if err != nil {
			t.Fatalf("resolve old product binary: %v", err)
		}
		oldInfo, statErr := os.Stat(oldBinary)
		if statErr != nil {
			t.Fatalf("stat old product binary: %v", statErr)
		}
		if !oldInfo.Mode().IsRegular() || oldInfo.Mode().Perm()&0o111 == 0 {
			t.Fatalf("old product binary is not an executable regular file: %s", oldBinary)
		}
		if oldBinary == binary {
			t.Fatal("mixed-version gate requires distinct current and old product binaries")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_HASHICORP_DRAIN_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-drain-processes-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_DRAIN_KEEP") == "1"
	systemdSupervised := os.Getenv(metaSystemdSupervisorEnv) == "1"
	supervised := os.Getenv("CPFS_META_HASHICORP_EXTERNAL_SUPERVISOR") == "1" || systemdSupervised
	if systemdSupervised {
		t.Logf("running HashiCorp serving-drain under real systemd transient units")
	}
	var supervisor *externalMetaSupervisor
	if supervised {
		supervisor = startExternalMetaSupervisor(t, root, temp)
	}
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
	t.Cleanup(func() {
		if supervised {
			supervisor.shutdown(t)
		} else {
			for i := len(processes) - 1; i >= 0; i-- {
				if processes[i] != nil {
					processes[i].terminate(t)
				}
			}
		}
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
		}
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if t.Failed() || keep {
			t.Logf("retained HashiCorp serving-drain artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove serving-drain artifacts: %v", err)
		}
	})
	var metaProcesses []*metaRestartProcess
	startBinary := func(executable, name string, args ...string) *metaRestartProcess {
		t.Helper()
		if supervised {
			process := supervisor.start(t, name, append([]string{executable}, args...))
			processes = append(processes, process)
			return process
		}
		process := startMetaRestartProcess(t, root, temp, name, executable, args)
		processes = append(processes, process)
		return process
	}
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		return startBinary(binary, name, args...)
	}
	kill := func(index int) {
		t.Helper()
		if supervised {
			supervisor.kill(t, metaProcesses[index])
			return
		}
		metaProcesses[index].killNine(t)
	}
	reserve := func() string {
		t.Helper()
		return backupFreeAddress(t)
	}
	metaInternal := []string{reserve(), reserve(), reserve()}
	dataAddresses := []string{reserve(), reserve(), reserve()}
	hashicorpInternal := []string{reserve(), reserve(), reserve()}
	gatewayURL := "http://" + reserve()
	hashicorpRelays := make([]*metaPartitionRelay, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range metaInternal {
		hashicorpRelays[i] = newMetaPartitionRelay(t, hashicorpInternal[i])
		relays = append(relays, hashicorpRelays[i])
		hashicorpAddresses[i] = hashicorpRelays[i].Address()
	}
	metaAddresses := metaInternal

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "drain-hashicorp-init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1", "meta-2", "meta-3"})
	hashicorpMembers := make([]string, 0, len(hashicorpAddresses))
	for i, address := range hashicorpAddresses {
		hashicorpMembers = append(hashicorpMembers, fmt.Sprintf("meta-%d@%s", i+1, address))
	}
	hashicorpPins := make([]string, 0, len(hashicorpMembers))
	for i := range hashicorpMembers {
		id := fmt.Sprintf("meta-%d", i+1)
		hashicorpPins = append(hashicorpPins, id+"="+tlsFixture.pins[id])
	}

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

	metaProcesses = make([]*metaRestartProcess, 3)
	metaArgs := make([][]string, 3)
	for i := range metaInternal {
		name := fmt.Sprintf("meta-%d", i+1)
		state := filepath.Join(root, name)
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaInternal[i], "--advertise", "http://" + metaAddresses[i],
			"--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL,
			"--consensus-engine", "hashicorp-raft", "--hashicorp-bind", hashicorpInternal[i], "--hashicorp-advertise", hashicorpAddresses[i],
			"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[i],
			"--hashicorp-private-key-file", tlsFixture.keyFiles[i], "--hashicorp-server-name", "127.0.0.1",
			"--hashicorp-members", strings.Join(hashicorpMembers, ","), "--hashicorp-peer-certificates", strings.Join(hashicorpPins, ","),
		}
		metaArgs[i] = args
		metaProcesses[i] = start(name, args...)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name, "server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataAddresses[i], "--advertise", "http://"+dataAddresses[i], "--directory", filepath.Join(root, name),
			"--heartbeat", "100ms", "--request-timeout", "30s", "--meta-server", "http://"+metaAddresses[0])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	t.Logf("initial HashiCorp serving leader meta-%d node=%s term=%d activation=%d", leader.index+1, leader.status.NodeID, leader.status.Term, leader.status.Activation)

	// Authority records activation in the applied FSM state before the local
	// Meta process finishes publishing its Files service. Between those two
	// events a client sees a fail-closed "initializing" refusal even though the
	// member is the leader. Retry only that bounded readiness window; every
	// other error is reported at once.
	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		var lastErr error
		for {
			client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
				Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
				ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
				AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
			})
			if err == nil {
				return client
			}
			lastErr = err
			lower := strings.ToLower(err.Error())
			if !strings.Contains(lower, "initializing") && !strings.Contains(lower, "is not published") {
				t.Fatalf("dial client through %s: %v", endpoint, err)
			}
			if dialCtx.Err() != nil {
				t.Fatalf("dial client through %s: %v", endpoint, lastErr)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	baseline := metaRestartPayload("hashicorp serving drain baseline", 64<<10)
	client := dial("http://" + metaAddresses[leader.index])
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
	beginDrainRPC := func(endpoint string) (cm.ServingDrainAdminResult, error) {
		t.Helper()
		rpc := adminRPC(endpoint)
		defer rpc.Close()
		var result cm.ServingDrainAdminResult
		callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		err := rpc.Call(callCtx, cm.MethodServingDrainBegin, cm.ServingDrainBeginRequest{}, &result)
		return result, err
	}
	waitLeaderDrainRetired := func(label, endpoint string) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		var code int
		var body string
		for time.Now().Before(deadline) && ctx.Err() == nil {
			if metaProcesses[leader.index].hasExited() {
				t.Fatalf("%s: leader meta-%d exited before retirement: %v", label, leader.index+1, metaProcesses[leader.index].exitError())
			}
			response, err := clientHTTP.Get(endpoint + "/healthz")
			if err != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			raw, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
			_ = response.Body.Close()
			code, body = response.StatusCode, strings.TrimSpace(string(raw))
			if code == http.StatusServiceUnavailable && strings.Contains(body, "Meta Files service is not published") {
				t.Logf("%s: leader serving generation retired: health=%d %s", label, code, body)
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("%s: leader did not retire its serving generation: health=%d body=%s ctx=%v", label, code, body, ctx.Err())
	}

	if oldBinary != "" {
		// Run a real pre-capability product ELF as one voter, then prove that a
		// current HashiCorp leader refuses every v2 begin before proposal. An
		// exact End followed by a downgrade to the old ELF repeats the refusal,
		// so both rollout directions remain fail-closed. The old member is
		// restarted on the same durable root; it is a compatibility peer, not a
		// synthetic capability-filtered fixture.
		leaderEndpoint := "http://" + metaAddresses[leader.index]
		leaderWant := leader.status
		if current, err := readMetaRuntimeStatus(ctx, leaderEndpoint, clientHTTP); err == nil {
			leaderWant = current
		}
		type mixedVersionCut struct {
			last      uint64
			committed uint64
			applied   uint64
		}
		readCuts := func() ([3]mixedVersionCut, [3]cm.Status) {
			t.Helper()
			var cuts [3]mixedVersionCut
			var statuses [3]cm.Status
			for i := range metaAddresses {
				status, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[i], clientHTTP)
				if err != nil {
					t.Fatalf("read mixed-version status meta-%d: %v", i+1, err)
				}
				statuses[i] = status
				cuts[i] = mixedVersionCut{last: status.Last, committed: status.Committed, applied: status.Applied}
			}
			return cuts, statuses
		}
		requireUnchangedCuts := func(label string, before [3]mixedVersionCut) {
			t.Helper()
			after, _ := readCuts()
			if after != before {
				t.Fatalf("%s advanced a member cut: before=%+v after=%+v", label, before, after)
			}
		}
		requireCapabilityRefusal := func(label string, before [3]mixedVersionCut) {
			t.Helper()
			result, err := beginDrainRPC(leaderEndpoint)
			if err == nil {
				t.Fatalf("%s unexpectedly created drain %+v", label, result.Drain)
			}
			remote, ok := err.(*cluster.RPCError)
			if !ok || remote.Code != cluster.CodeUnavailable || !strings.Contains(remote.Message, "serving-drain-v2 capability gate") {
				t.Fatalf("%s error=%T %v, want CodeUnavailable capability refusal", label, err, err)
			}
			requireUnchangedCuts(label, before)
			if drains := drainStatus(leaderEndpoint).Drains; len(drains) != 0 {
				t.Fatalf("%s left active drains: %+v", label, drains)
			}
			t.Logf("%s refused before proposal: %v", label, err)
		}
		restartWithCurrent := func(index int, label string) cm.Status {
			t.Helper()
			metaProcesses[index].terminate(t)
			metaProcesses[index] = start(label, metaArgs[index]...)
			want := leaderWant
			if current, err := readMetaRuntimeStatus(ctx, leaderEndpoint, clientHTTP); err == nil {
				want = current
			}
			return waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[index], metaProcesses[index], want, clientHTTP)
		}

		preGate := (leader.index + 1) % len(metaAddresses)
		metaProcesses[preGate].terminate(t)
		metaProcesses[preGate] = startBinary(oldBinary, fmt.Sprintf("meta-%d-pre-gate", preGate+1), metaArgs[preGate]...)
		oldStatus := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[preGate], metaProcesses[preGate], leaderWant, clientHTTP)
		if oldStatus.Role == cm.Leader {
			t.Fatalf("old pre-gate product ELF unexpectedly won leadership: %+v", oldStatus)
		}
		beforeUpgrade, _ := readCuts()
		requireCapabilityRefusal("rolling upgrade with a pre-gate voter", beforeUpgrade)

		upgraded := restartWithCurrent(preGate, fmt.Sprintf("meta-%d-upgraded", preGate+1))
		upgradedBegin, err := beginDrainRPC(leaderEndpoint)
		if err != nil {
			t.Fatalf("drain after upgrading the pre-gate voter: %v", err)
		}
		if upgradedBegin.Drain == nil || upgradedBegin.Drain.NodeID != leader.status.NodeID {
			t.Fatalf("drain after upgrading the pre-gate voter returned %+v", upgradedBegin)
		}
		upgradedDrain := *upgradedBegin.Drain
		// Begin commits before the runtime observes and retires the Files
		// generation. Waiting for the fail-closed health state before the separate
		// exact-End RPC avoids sending End through a generation that is closing.
		waitLeaderDrainRetired("after upgrading the pre-gate voter", leaderEndpoint)
		ended := runDrainCLI("drain-mixed-version-end", "end", leaderEndpoint,
			"--node-id", upgradedDrain.NodeID, "--id", upgradedDrain.ID, "--epoch", fmt.Sprint(upgradedDrain.Epoch))
		if len(ended.Drains) != 0 {
			t.Fatalf("mixed-version End left active drains: %+v", ended.Drains)
		}
		waitMetaRestartProcessHealth(t, ctx, leaderEndpoint, metaProcesses[leader.index])
		wantAfterEnd := leaderWant
		if current, err := readMetaRuntimeStatus(ctx, leaderEndpoint, clientHTTP); err == nil {
			wantAfterEnd = current
		}
		waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[preGate], metaProcesses[preGate], wantAfterEnd, clientHTTP)
		t.Logf("pre-gate voter meta-%d became ready at last=%d applied=%d; begin/end passed after its upgrade", preGate+1, upgraded.Last, upgraded.Applied)

		downgraded := (leader.index + 2) % len(metaAddresses)
		metaProcesses[downgraded].terminate(t)
		metaProcesses[downgraded] = startBinary(oldBinary, fmt.Sprintf("meta-%d-downgraded", downgraded+1), metaArgs[downgraded]...)
		downgradedStatus := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[downgraded], metaProcesses[downgraded], wantAfterEnd, clientHTTP)
		if downgradedStatus.Role == cm.Leader {
			t.Fatalf("downgraded product ELF unexpectedly won leadership: %+v", downgradedStatus)
		}
		beforeDowngrade, _ := readCuts()
		requireCapabilityRefusal("rolling downgrade with a pre-gate voter", beforeDowngrade)

		restored := restartWithCurrent(downgraded, fmt.Sprintf("meta-%d-restored", downgraded+1))
		restoredBegin, err := beginDrainRPC(leaderEndpoint)
		if err != nil {
			t.Fatalf("drain after restoring the downgraded voter: %v", err)
		}
		if restoredBegin.Drain == nil {
			t.Fatal("drain after restoring the downgraded voter returned no record")
		}
		waitLeaderDrainRetired("after restoring the downgraded voter", leaderEndpoint)
		clearRestored := runDrainCLI("drain-mixed-version-restored-end", "end", leaderEndpoint,
			"--node-id", restoredBegin.Drain.NodeID, "--id", restoredBegin.Drain.ID, "--epoch", fmt.Sprint(restoredBegin.Drain.Epoch))
		if len(clearRestored.Drains) != 0 {
			t.Fatalf("restored-voter End left active drains: %+v", clearRestored.Drains)
		}
		waitMetaRestartProcessHealth(t, ctx, leaderEndpoint, metaProcesses[leader.index])
		t.Logf("downgraded voter meta-%d returned at last=%d applied=%d; begin/end passed after restoration", downgraded+1, restored.Last, restored.Applied)
	}

	if os.Getenv("CPFS_HASHICORP_DRAIN_FOLLOWER_TARGET") == "1" {
		// Exercise the follower pre-serving lane against real HashiCorp voter
		// discovery before using the leader-self drain below. The target has no
		// Files generation, so the leader must verify its applied status and
		// current HashiCorp membership, record only that NodeID, and leave the
		// serving leader writable.
		followerTarget := (leader.index + 1) % len(metaAddresses)
		leaderWant := leader.status
		if current, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[leader.index], clientHTTP); err == nil {
			leaderWant = current
		}
		followerStatus := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[followerTarget], metaProcesses[followerTarget], leaderWant, clientHTTP)
		followerBegin := runDrainCLI("drain-hashicorp-follower-begin", "begin", "http://"+metaAddresses[followerTarget],
			"--expect-node", followerStatus.NodeID)
		if followerBegin.Drain == nil {
			t.Fatal("HashiCorp follower serving drain begin returned no record")
		}
		preserving := *followerBegin.Drain
		if preserving.NodeID != followerStatus.NodeID || preserving.Phase != "preserving" || preserving.Version != 2 ||
			preserving.ID == "" || preserving.Epoch == 0 || len(preserving.Evidence) != 0 {
			t.Fatalf("unexpected HashiCorp follower drain: %+v target=%+v", preserving, followerStatus)
		}
		if drains := drainStatus("http://" + metaAddresses[leader.index]).Drains; len(drains) != 1 || drains[0].NodeID != followerStatus.NodeID {
			t.Fatalf("HashiCorp leader view after follower drain: %+v", drains)
		}
		followerWrite := metaRestartPayload("hashicorp leader remains writable after follower drain", 64<<10)
		client = dial("http://" + metaAddresses[leader.index])
		writeMetaRestartFile(t, ctx, client, "drain-follower-writable.bin", followerWrite)
		readMetaRestartFile(t, ctx, client, "drain-follower-writable.bin", followerWrite)
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
		clearFollower := runDrainCLI("drain-hashicorp-follower-end", "end", "http://"+metaAddresses[leader.index],
			"--node-id", preserving.NodeID, "--id", preserving.ID, "--epoch", fmt.Sprint(preserving.Epoch))
		if len(clearFollower.Drains) != 0 {
			t.Fatalf("HashiCorp follower End left active drains: %+v", clearFollower.Drains)
		}
		t.Logf("HashiCorp follower meta-%d recorded and cleared pre-serving drain id=%s epoch=%d; leader meta-%d stayed writable",
			followerTarget+1, preserving.ID, preserving.Epoch, leader.index+1)
	}

	// Send the mutation to a follower on purpose: server-side forwarding must
	// resolve the exact applied leader term and execute the owner barrier on
	// the leader, not on the contacted process.
	follower := (leader.index + 1) % len(metaAddresses)
	begin := runDrainCLI("drain-begin", "begin", "http://"+metaAddresses[follower])
	if begin.Drain == nil {
		t.Fatal("serving drain begin returned no record")
	}
	t.Logf("serving drain begin forwarded from follower meta-%d to leader meta-%d", follower+1, leader.index+1)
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
		t.Fatalf("drain evidence does not bind the HashiCorp leader barrier: %+v", proof)
	}
	t.Logf("HashiCorp serving leader meta-%d drained id=%s epoch=%d namespaces=%d", leader.index+1, drain.ID, drain.Epoch, len(proof.Namespaces))

	blocked, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: "http://" + metaAddresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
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
			t.Fatal("publication succeeded after the HashiCorp serving drain was applied")
		}
		t.Logf("publication refused after drain: %v", createErr)
		if err := blocked.Close(); err != nil {
			t.Fatal(err)
		}
	}

	old := leader.index
	kill(old)
	replacement := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, old)
	t.Logf("replacement HashiCorp serving leader meta-%d term=%d while the old member is stopped", replacement.index+1, replacement.status.Term)
	metaProcesses[old] = start(fmt.Sprintf("meta-%d-restarted", old+1), metaArgs[old]...)
	want := replacement.status
	if current, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[replacement.index], clientHTTP); err == nil {
		want = current
	}
	rejoined := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[old], metaProcesses[old], want, clientHTTP)
	if status := drainStatus("http://" + metaAddresses[old]); len(status.Drains) != 1 || status.Drains[0].ID != drain.ID || status.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("restarted HashiCorp member did not retain the applied drain: %+v", status.Drains)
	}
	listed := runDrainCLI("drain-status-replacement", "status", "http://"+metaAddresses[replacement.index])
	if len(listed.Drains) != 1 || listed.Drains[0].NodeID != drain.NodeID || listed.Drains[0].ID != drain.ID || listed.Drains[0].Epoch != drain.Epoch {
		t.Fatalf("replacement did not observe the exact HashiCorp drain: %+v", listed.Drains)
	}
	t.Logf("restarted meta-%d caught up at last=%d applied=%d and retained drain through replacement meta-%d", old+1, rejoined.Last, rejoined.Applied, replacement.index+1)

	// Applied journal watermarks alone can come from the restarted member's
	// local disk. Commit one new journal entry through the replacement and wait
	// for the restarted member to apply it, so the only eligible campaigner is
	// provably up to date before the replacement is removed.
	rejoinPayload := metaRestartPayload("hashicorp serving drain rejoin", 64<<10)
	rejoinClient := dial("http://" + metaAddresses[replacement.index])
	writeMetaRestartFile(t, ctx, rejoinClient, "drain-rejoin.bin", rejoinPayload)
	readMetaRestartFile(t, ctx, rejoinClient, "drain-rejoin.bin", rejoinPayload)
	if err := rejoinClient.Close(); err != nil {
		t.Fatal(err)
	}
	advanced := replacement.status
	if current, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[replacement.index], clientHTTP); err == nil {
		advanced = current
	}
	if advanced.Applied <= rejoined.Applied {
		t.Fatalf("HashiCorp replacement journal did not advance: rejoined=%d advanced=%d", rejoined.Applied, advanced.Applied)
	}
	caughtUp := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[old], metaProcesses[old], advanced, clientHTTP)
	t.Logf("restarted meta-%d applied the new replacement journal entry last=%d applied=%d term=%d leader=%s", old+1, caughtUp.Last, caughtUp.Applied, caughtUp.Term, caughtUp.LeaderID)

	kill(replacement.index)
	deadline := time.Now().Add(30 * time.Second)
	third := 3 - old - replacement.index
	lastDiagnostic := time.Time{}
	var winner cm.Status
	for time.Now().Before(deadline) && ctx.Err() == nil {
		for _, index := range []int{old, third} {
			if metaProcesses[index].hasExited() {
				t.Fatalf("surviving member meta-%d exited while waiting for a new leader: %v", index+1, metaProcesses[index].exitError())
			}
		}
		oldStatus, oldErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[old], clientHTTP)
		thirdStatus, thirdErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[third], clientHTTP)
		if time.Since(lastDiagnostic) >= time.Second {
			t.Logf("post-replacement leadership wait: meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v; meta-%d role=%s term=%d leader=%q active=%t ready=%t applied=%d err=%v",
				old+1, oldStatus.Role, oldStatus.Term, oldStatus.LeaderID, oldStatus.Active, oldStatus.Ready, oldStatus.Applied, oldErr,
				third+1, thirdStatus.Role, thirdStatus.Term, thirdStatus.LeaderID, thirdStatus.Active, thirdStatus.Ready, thirdStatus.Applied, thirdErr)
			lastDiagnostic = time.Now()
		}
		if oldErr != nil || thirdErr != nil {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if oldStatus.Role == cm.Leader && thirdStatus.Role == cm.Leader {
			t.Fatalf("both surviving HashiCorp members claim leadership: meta-%d term=%d and meta-%d term=%d",
				old+1, oldStatus.Term, third+1, thirdStatus.Term)
		}
		candidate := oldStatus
		if thirdStatus.Role == cm.Leader {
			candidate = thirdStatus
		}
		if candidate.Role == cm.Leader && candidate.Term > caughtUp.Term {
			if candidate.LeaderID != candidate.NodeID {
				t.Fatalf("HashiCorp leader %s reports leader id %q", candidate.NodeID, candidate.LeaderID)
			}
			winner = candidate
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if winner.NodeID == "" {
		t.Fatalf("no surviving HashiCorp member became leader after the replacement was killed: %+v ctx=%v", winner, ctx.Err())
	}
	leaderIndex := old
	if winner.NodeID != drain.NodeID {
		leaderIndex = third
	}
	leaderEndpoint := "http://" + metaAddresses[leaderIndex]
	drainedSelfElected := leaderIndex == old
	t.Logf("post-replacement HashiCorp leader meta-%d term=%d drained_self_elected=%t", leaderIndex+1, winner.Term, drainedSelfElected)

	health := func(index int) (int, string) {
		t.Helper()
		response, err := clientHTTP.Get("http://" + metaAddresses[index] + "/healthz")
		if err != nil {
			t.Fatalf("meta-%d health request: %v", index+1, err)
		}
		body, _ := io.ReadAll(io.LimitReader(response.Body, 4<<10))
		_ = response.Body.Close()
		return response.StatusCode, strings.TrimSpace(string(body))
	}
	oldCode, oldBody := health(old)
	// Sample across a full interval: the drained member must never publish its
	// Files generation, not merely miss a single probe.
	for i := 0; i < 10; i++ {
		if oldCode, oldBody = health(old); oldCode == http.StatusOK {
			t.Fatalf("drained HashiCorp member republished Files: health=%d body=%s", oldCode, oldBody)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if drainedSelfElected {
		if winner.Active {
			t.Fatalf("drained self-elected leader reports Active=true: %+v", winner)
		}
		t.Logf("drained HashiCorp member meta-%d won term %d and stayed unpublished: health=%d %s", old+1, winner.Term, oldCode, oldBody)
	} else {
		// HashiCorp Raft has no weighted priority, so either survivor may win.
		// Activation publishes the Files generation after the election settles;
		// poll the elected member's own applied status instead of sampling a
		// single instant between the term bump and the activation hook.
		activationDeadline := time.Now().Add(30 * time.Second)
		var activated cm.Status
		for time.Now().Before(activationDeadline) && ctx.Err() == nil {
			status, err := readMetaRuntimeStatus(ctx, leaderEndpoint, clientHTTP)
			if err == nil {
				activated = status
				if status.Role == cm.Leader && status.NodeID == winner.NodeID && status.Active && status.Ready {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		if activated.Role != cm.Leader || activated.NodeID != winner.NodeID || !activated.Active || !activated.Ready {
			t.Fatalf("non-drained HashiCorp leader did not activate: %+v", activated)
		}
		winner = activated
		// Activation precedes local publication, so a single probe can land in
		// the fail-closed gap. Converge on 200 within the same bounded window
		// and fail if the elected member never publishes.
		var code int
		var body string
		healthDeadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(healthDeadline) && ctx.Err() == nil {
			if code, body = health(leaderIndex); code == http.StatusOK {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if code != http.StatusOK {
			t.Fatalf("non-drained HashiCorp leader meta-%d is not serving: health=%d body=%s", leaderIndex+1, code, body)
		}
		t.Logf("non-drained HashiCorp member meta-%d won term %d while drained meta-%d stayed unpublished: health=%d %s", leaderIndex+1, winner.Term, old+1, oldCode, oldBody)
	}

	// Exact End in the v2 capability contract requires every HashiCorp voter,
	// including the replacement that this lifecycle intentionally killed.
	// Bring that voter back on its existing durable root and wait for its own
	// applied state and current-leader binding before proposing End. This is
	// test sequencing, not a relaxation of the production all-voter gate.
	replacementWant := winner
	if current, err := readMetaRuntimeStatus(ctx, leaderEndpoint, clientHTTP); err == nil {
		replacementWant = current
	}
	metaProcesses[replacement.index] = start(fmt.Sprintf("meta-%d-final-rejoin", replacement.index+1), metaArgs[replacement.index]...)
	finalRejoin := waitMetaRuntimeFollowerApplied(t, ctx, "http://"+metaAddresses[replacement.index], metaProcesses[replacement.index], replacementWant, clientHTTP)
	t.Logf("killed replacement meta-%d rejoined before exact End at last=%d applied=%d term=%d leader=%s", replacement.index+1, finalRejoin.Last, finalRejoin.Applied, finalRejoin.Term, finalRejoin.LeaderID)

	end := runDrainCLI("drain-end", "end", leaderEndpoint,
		"--node-id", drain.NodeID, "--id", drain.ID, "--epoch", fmt.Sprint(drain.Epoch))
	if len(end.Drains) != 0 {
		t.Fatalf("exact End left active drains: %+v", end.Drains)
	}
	after := metaRestartPayload("hashicorp serving drain after exact end", 64<<10)
	client = dial(leaderEndpoint)
	writeMetaRestartFile(t, ctx, client, "drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "drain-after.bin", after)
	readMetaRestartFile(t, ctx, client, "drain-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "drain-rejoin.bin", rejoinPayload)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if drainedSelfElected {
		waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddresses[old], metaProcesses[old])
		reader := dial("http://" + metaAddresses[old])
		readMetaRestartFile(t, ctx, reader, "drain-after.bin", after)
		readMetaRestartFile(t, ctx, reader, "drain-baseline.bin", baseline)
		readMetaRestartFile(t, ctx, reader, "drain-rejoin.bin", rejoinPayload)
		if err := reader.Close(); err != nil {
			t.Fatal(err)
		}
		t.Logf("exact End through the drained leader reactivated meta-%d at term=%d; new write/read and baseline/rejoin reads succeeded", old+1, winner.Term)
	} else {
		// The drained member lost the post-failover election and is now a
		// standby follower. Only a serving leader republishes a Files
		// generation, so this branch must not expect the follower to open for
		// clients; prove instead that the exact End removed the record from the
		// follower's own applied state and that the elected leader serves the
		// new and the earlier data. The drained-self-elected branch above and
		// the weighted three-process gate cover reactivation of the drained
		// member itself.
		if status := drainStatus("http://" + metaAddresses[old]); len(status.Drains) != 0 {
			t.Fatalf("exact End left the drained follower's applied state active: %+v", status.Drains)
		}
		if code, body := health(old); code == http.StatusOK {
			t.Fatalf("inactive standby follower meta-%d published Files: health=%d body=%s", old+1, code, body)
		}
		t.Logf("exact End through undrained leader meta-%d cleared the drained standby meta-%d applied record and the leader served new and previous data at term=%d", leaderIndex+1, old+1, winner.Term)
	}
}
