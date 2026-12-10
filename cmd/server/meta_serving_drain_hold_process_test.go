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
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle runs the real
// product binary as three weighted Meta and three RF3 Data processes, installs
// one operator-owned fence+hold through the same owner-barrier RPC that the
// started-rollback prepare uses, and then records a serving drain against that
// exact applied hold. The drained member is SIGKILLed, a replacement forms a
// control-plane leader, the original member restarts from the same roots, and
// the member is finally forced to lead so it can release only its own exact
// drain. The migration fence and its operation token must survive the drain
// End: serving stays retired until the rollback/clear protocol runs. This is
// same-host multi-process evidence, not an external supervisor, cross-host or
// power-loss qualification.
func TestMetaServingDrainUnderMigrationHoldExternalProcessLifecycle(t *testing.T) {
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
	root, err := os.MkdirTemp(workRoot, "compactfs-hold-drain-processes-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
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
			t.Logf("retained hold-drain artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove hold-drain artifacts: %v", err)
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
	initResult := runMetaRestartCLI(t, ctx, root, temp, "hold-drain-init", binary,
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
	baseline := metaRestartPayload("hold drain baseline", 64<<10)
	client := dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "hold-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "hold-baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	waitDrain := func(label, endpoint string, want cm.ServingDrain) cm.ServingDrainAdminResult {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last cm.ServingDrainAdminResult
		for time.Now().Before(deadline) && ctx.Err() == nil {
			rpc, dialErr := cluster.DialRPC(ctx, endpoint+"/v1/control", admin.RPCConfig())
			if dialErr != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			callCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			var result cm.ServingDrainAdminResult
			err := rpc.Call(callCtx, cm.MethodServingDrainStatus, struct{}{}, &result)
			stop()
			_ = rpc.Close()
			if err == nil {
				last = result
				for _, drain := range result.Drains {
					if drain.NodeID == want.NodeID && drain.ID == want.ID && drain.Epoch == want.Epoch {
						return result
					}
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("%s did not observe drain %s epoch %d: %+v ctx=%v", label, want.ID, want.Epoch, last.Drains, ctx.Err())
		return cm.ServingDrainAdminResult{}
	}
	waitDrainAbsent := func(label, endpoint string, want cm.ServingDrain) cm.ServingDrainAdminResult {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last cm.ServingDrainAdminResult
		for time.Now().Before(deadline) && ctx.Err() == nil {
			rpc, dialErr := cluster.DialRPC(ctx, endpoint+"/v1/control", admin.RPCConfig())
			if dialErr != nil {
				time.Sleep(20 * time.Millisecond)
				continue
			}
			callCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			var result cm.ServingDrainAdminResult
			err := rpc.Call(callCtx, cm.MethodServingDrainStatus, struct{}{}, &result)
			stop()
			_ = rpc.Close()
			if err == nil {
				last = result
				present := false
				for _, drain := range result.Drains {
					if drain.NodeID == want.NodeID && drain.ID == want.ID && drain.Epoch == want.Epoch {
						present = true
						break
					}
				}
				if !present {
					return result
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("%s still observed drain %s epoch %d: %+v ctx=%v", label, want.ID, want.Epoch, last.Drains, ctx.Err())
		return cm.ServingDrainAdminResult{}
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
	waitFencedLeaderExcept := func(label string, excluded int, afterTerm uint64) (int, cm.Status) {
		t.Helper()
		deadline := time.Now().Add(40 * time.Second)
		var last string
		for time.Now().Before(deadline) && ctx.Err() == nil {
			leaders := make([]int, 0, 2)
			var status cm.Status
			parts := make([]string, 0, 3)
			for i := range metaURLs {
				if i == excluded || metaProcesses[i] == nil || metaProcesses[i].hasExited() {
					continue
				}
				current, err := readMetaRuntimeStatus(ctx, metaURLs[i], clientHTTP)
				if err != nil {
					parts = append(parts, fmt.Sprintf("meta-%d err=%v", i+1, err))
					continue
				}
				parts = append(parts, fmt.Sprintf("meta-%d role=%s term=%d leader=%q active=%t ready=%t voting=%t last=%d committed=%d applied=%d", i+1, current.Role, current.Term, current.LeaderID, current.Active, current.Ready, current.VotingReady, current.Last, current.Committed, current.Applied))
				if current.Role == cm.Leader && current.LeaderID == current.NodeID && current.Term > afterTerm {
					leaders = append(leaders, i)
					status = current
				}
			}
			if len(leaders) > 1 {
				t.Fatalf("%s found multiple fenced leaders: %v", label, parts)
			}
			if len(leaders) == 1 {
				return leaders[0], status
			}
			last = strings.Join(parts, "; ")
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("%s found no fenced leader after term %d: %s ctx=%v", label, afterTerm, last, ctx.Err())
		return -1, cm.Status{}
	}

	// One operator-owned fence+hold through the real owner barrier. The
	// contacted member must be the active stable serving leader.
	fenceTemplate := cm.NewMigrationFenceTemplate(strings.Repeat("5", 32), strings.Repeat("6", 32), strings.Repeat("7", 32),
		cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1})
	token := strings.Repeat("c", 64)
	fencedRPC := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: metaURLs[leader.index] + "/v1/control", RPC: admin.RPCConfig()}
	var fenced cm.MigrationAdminResult
	// The owner barrier refuses local Authority contention instead of waiting
	// (a held FSM/native barrier would otherwise deadlock). Data heartbeats and
	// lease traffic make a first attempt legitimately lose that race, so retry
	// the same immutable template/token; Authority's fence+hold begin is
	// idempotent for that exact identity.
	fenceDeadline := time.Now().Add(20 * time.Second)
	for {
		fenced, err = fencedRPC.BeginWithFence(ctx, fenceTemplate, token)
		if err == nil {
			break
		}
		if time.Now().After(fenceDeadline) || ctx.Err() != nil {
			t.Fatalf("install fence+hold through the owner barrier: %v", err)
		}
		t.Logf("fence+hold owner barrier refused this attempt, retrying: %v", err)
		time.Sleep(250 * time.Millisecond)
	}
	if fenced.Fence == nil || fenced.Operation == nil || fenced.Fence.OperationToken != token ||
		fenced.Operation.MigrationID != fenceTemplate.MigrationID || fenced.Operation.Token != token {
		t.Fatalf("fence+hold response drift: %+v", fenced)
	}
	if len(fenced.QuiesceEvidence) == 0 {
		t.Fatal("fence+hold response carries no owner evidence")
	}
	operation := *fenced.Operation
	retired := waitFencedRetired(t, ctx, metaURLs, metaProcesses, clientHTTP, fenced.Fence.MigrationID)
	t.Logf("fence %s applied on three Meta, serving retired: leader terms=%s", operation.MigrationID, retired)

	// The ordinary active-leader drain lane must stay closed on every member.
	ordinaryArgs := []string{"server", "drain", "begin", "-c", emptyConfig, "--cluster-config", adminPath, "--server", metaURLs[leader.index], "--timeout", "20s"}
	_, _, ordinary := runMetaRestartCLIExpectFailure(t, ctx, root, temp, "hold-drain-ordinary-refused", binary, ordinaryArgs...)
	t.Logf("ordinary drain begin refused under the fence: %v", ordinary)

	retiredLeader, err := readMetaRuntimeStatus(ctx, metaURLs[leader.index], clientHTTP)
	if err != nil {
		t.Fatalf("retired leader status after fence: %v", err)
	}

	begin := runDrainCLI("hold-drain-begin", "begin", metaURLs[leader.index],
		"--migration-id", operation.MigrationID, "--token", token)
	if begin.Drain == nil {
		t.Fatal("drain begin under the hold returned no record")
	}
	drain := *begin.Drain
	if drain.NodeID != leader.status.NodeID || drain.ID == "" || drain.Epoch == 0 || len(drain.Evidence) == 0 ||
		drain.Applied != retiredLeader.Applied || drain.ConsensusEpoch != retiredLeader.Epoch ||
		drain.Term != retiredLeader.Term || drain.Activation != retiredLeader.Activation || drain.HeadHash != retiredLeader.HeadHash {
		t.Fatalf("unexpected hold drain record: %+v retired=%+v leader=%+v", drain, retiredLeader, leader.status)
	}
	if len(begin.Drains) != 1 || begin.Drains[0].ID != drain.ID {
		t.Fatalf("hold drain begin active set=%+v", begin.Drains)
	}
	canonicalEvidence, err := canonicalJSONObject(fenced.QuiesceEvidence)
	if err != nil {
		t.Fatal(err)
	}
	gotEvidence, err := canonicalJSONObject(drain.Evidence)
	if err != nil {
		t.Fatalf("normalize drain evidence: %v", err)
	}
	if string(gotEvidence) != string(canonicalEvidence) {
		t.Fatalf("drain evidence differs from the owner barrier evidence: got=%s want=%s", gotEvidence, canonicalEvidence)
	}
	t.Logf("meta-%d recorded drain id=%s epoch=%d against hold %s", leader.index+1, drain.ID, drain.Epoch, operation.MigrationID)

	// A healthy follower must prove the same applied hold locally before its
	// exact status is forwarded to the retired leader. This exercises the
	// migration-hold follower lane in the real product process/relay setup,
	// rather than treating the leader-self record as a generic follower gate.
	followerIndex := (leader.index + 1) % 3
	followerStatus, err := readMetaRuntimeStatus(ctx, metaURLs[followerIndex], clientHTTP)
	if err != nil {
		t.Fatalf("follower status under the hold: %v", err)
	}
	if followerStatus.Role != cm.Follower || !followerStatus.Ready || followerStatus.Active || followerStatus.Pending ||
		!followerStatus.VotingReady || followerStatus.LeaderID != retiredLeader.NodeID || followerStatus.Term != retiredLeader.Term {
		t.Fatalf("target is not a healthy applied follower under the hold: %+v leader=%+v", followerStatus, retiredLeader)
	}
	followerBegin := runDrainCLI("hold-drain-follower-begin", "begin", metaURLs[followerIndex],
		"--expect-node", followerStatus.NodeID, "--migration-id", operation.MigrationID, "--token", token)
	if followerBegin.Drain == nil {
		t.Fatal("follower drain begin under the hold returned no record")
	}
	followerDrain := *followerBegin.Drain
	if followerDrain.NodeID != followerStatus.NodeID || followerDrain.ID == "" || followerDrain.Epoch == 0 ||
		followerDrain.Phase != "preserving" || followerDrain.Version != 2 || len(followerDrain.Evidence) != 0 ||
		followerDrain.Incarnation != followerStatus.Incarnation || followerDrain.ConsensusEpoch != followerStatus.Epoch ||
		followerDrain.Term != followerStatus.Term || followerDrain.Applied != followerStatus.Applied ||
		followerDrain.HeadHash != followerStatus.HeadHash {
		t.Fatalf("unexpected follower drain under the hold: %+v target=%+v", followerDrain, followerStatus)
	}
	if len(followerBegin.Drains) != 2 {
		t.Fatalf("follower drain active set=%+v, want leader and follower records", followerBegin.Drains)
	}
	waitDrain("follower target after begin", metaURLs[followerIndex], followerDrain)
	waitDrain("leader view of follower drain", metaURLs[leader.index], followerDrain)
	t.Logf("meta-%d follower drain id=%s epoch=%d committed against hold %s", followerIndex+1, followerDrain.ID, followerDrain.Epoch, operation.MigrationID)

	blocked, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
		Server: metaURLs[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
	})
	if err != nil {
		t.Logf("client admission refused under the fence: %v", err)
	} else {
		file, createErr := blocked.CreateData(ctx, 1, "hold-blocked.bin", 0)
		if createErr == nil {
			_ = file.Close(ctx)
			_ = blocked.Close()
			t.Fatal("publication succeeded while the migration fence retired serving")
		}
		t.Logf("publication refused under the fence: %v", createErr)
		if err := blocked.Close(); err != nil {
			t.Fatal(err)
		}
	}

	peer := (leader.index + 1) % 3
	waitDrain("peer before failover", metaURLs[peer], drain)

	old := leader.index
	oldTerm := leader.status.Term
	metaProcesses[old].killNine(t)
	replacementIndex, replacement := waitFencedLeaderExcept("replacement after drain leader SIGKILL", old, oldTerm)
	t.Logf("fenced replacement meta-%d term=%d while drained meta-%d is stopped", replacementIndex+1, replacement.Term, old+1)
	waitDrain("replacement before restart", metaURLs[replacementIndex], drain)
	waitDrain("replacement retains follower drain", metaURLs[replacementIndex], followerDrain)

	metaProcesses[old] = start(fmt.Sprintf("meta-%d-hold-restarted", old+1), metaArgs[old]...)
	waitDrain("restarted drained member", metaURLs[old], drain)
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP); err == nil {
		if current.Active {
			t.Fatalf("restarted member did not retain the retired fence: %+v", current)
		}
	}
	t.Logf("restarted meta-%d reapplied the fence+hold and the exact drain", old+1)
	// A restarted voter must finish log recovery and replicate the
	// replacement's tail before the replacement is removed. A priority-0
	// voter may hold the newest tail but never campaigns, so removing the
	// serving leader while the only eligible campaigner is still behind
	// yields a correctly refused election and no leader to replicate from.
	replacementStatus, err := readMetaRuntimeStatus(ctx, metaURLs[replacementIndex], clientHTTP)
	if err != nil {
		t.Fatalf("replacement status before restart catch-up: %v", err)
	}
	wantLast, wantCommitted, wantApplied := replacementStatus.Last, replacementStatus.Committed, replacementStatus.Applied
	remaining := 3 - old - replacementIndex
	if remainingStatus, err := readMetaRuntimeStatus(ctx, metaURLs[remaining], clientHTTP); err == nil {
		if remainingStatus.Last > wantLast {
			wantLast = remainingStatus.Last
		}
		if remainingStatus.Committed > wantCommitted {
			wantCommitted = remainingStatus.Committed
		}
		if remainingStatus.Applied > wantApplied {
			wantApplied = remainingStatus.Applied
		}
	}
	catchUpDeadline := time.Now().Add(30 * time.Second)
	var caughtUp cm.Status
	for time.Now().Before(catchUpDeadline) && ctx.Err() == nil {
		current, err := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
		if err == nil {
			caughtUp = current
			if current.VotingReady && current.LeaderID == replacementStatus.NodeID &&
				current.Last >= wantLast && current.Committed >= wantCommitted && current.Applied >= wantApplied {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !caughtUp.VotingReady || caughtUp.LeaderID != replacementStatus.NodeID ||
		caughtUp.Last < wantLast || caughtUp.Committed < wantCommitted || caughtUp.Applied < wantApplied {
		t.Fatalf("restarted drained member did not catch up with replacement meta-%d: got=%+v want last=%d committed=%d applied=%d leader=%s ctx=%v",
			replacementIndex+1, caughtUp, wantLast, wantCommitted, wantApplied, replacementStatus.NodeID, ctx.Err())
	}
	t.Logf("restarted meta-%d caught up at last=%d committed=%d applied=%d under replacement meta-%d",
		old+1, caughtUp.Last, caughtUp.Committed, caughtUp.Applied, replacementIndex+1)

	// Force the drained member to lead the remaining quorum so it can release
	// exactly its own record without activation.
	metaProcesses[replacementIndex].killNine(t)
	drainedIndex, drainedLeader := waitFencedLeaderExcept("drained leader", replacementIndex, replacement.Term)
	if drainedIndex != old {
		t.Fatalf("unexpected fenced leader meta-%d, want the drained member meta-%d", drainedIndex+1, old+1)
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
	t.Logf("drained leader meta-%d term=%d stayed unpublished: health=%d %s", old+1, drainedLeader.Term, healthResponse.StatusCode, strings.TrimSpace(string(healthBody)))

	end := runDrainCLI("hold-drain-end", "end", metaURLs[old],
		"--node-id", drain.NodeID, "--id", drain.ID, "--epoch", fmt.Sprint(drain.Epoch))
	if len(end.Drains) != 1 || end.Drains[0].ID != followerDrain.ID {
		t.Fatalf("leader exact End left unexpected active drains: %+v", end.Drains)
	}
	// Ending the drain must not clear the operator hold or reactivate serving.
	statusRPC := clusterruntime.MigrationAuthorityOperationRPC{Endpoint: metaURLs[old] + "/v1/control", RPC: admin.RPCConfig()}
	status, err := statusRPC.Status(ctx)
	if err != nil {
		t.Fatalf("migration status after drain End: %v", err)
	}
	if status.Fence == nil || status.Fence.OperationToken != token || status.Operation == nil || *status.Operation != operation {
		t.Fatalf("drain End changed the operator hold: %+v", status)
	}
	if status.Status.Active {
		t.Fatal("drain End reactivated serving under an applied fence")
	}
	httpResponse, err := clientHTTP.Get(metaURLs[old] + "/healthz")
	if err != nil {
		t.Fatalf("health after drain End: %v", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(httpResponse.Body, 4<<10))
	_ = httpResponse.Body.Close()
	if httpResponse.StatusCode == http.StatusOK {
		t.Fatal("serving republished after drain End while the fence is held")
	}
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP); err == nil {
		if current.Active {
			t.Fatalf("authority became active after drain End under the fence: %+v", current)
		}
	}
	t.Logf("exact drain End released only the member record; fence %s and hold remain applied", operation.MigrationID)
	followerEnd := runDrainCLI("hold-drain-follower-end", "end", metaURLs[old],
		"--node-id", followerDrain.NodeID, "--id", followerDrain.ID, "--epoch", fmt.Sprint(followerDrain.Epoch),
		"--migration-id", operation.MigrationID, "--token", token)
	if len(followerEnd.Drains) != 0 {
		t.Fatalf("follower exact End left active drains: %+v", followerEnd.Drains)
	}

	// Roll back the operator hold and clear the exact fence through the same
	// authenticated control plane, then require the drained member to
	// reactivate and serve again. The pre-fence baseline must still read back:
	// this is the rollback half of the started-rollback composition, not a
	// test-only reactivation shortcut.
	//
	// Ending the operation requires the all-voter migration-hold capability
	// barrier, so with the killed replacement still down it must fail closed
	// and leave the exact token installed. Restarting that member from its
	// durable roots is part of the rollback, not a bypass.
	_, endErr := statusRPC.End(ctx, operation)
	var refusedRPC *cluster.RPCError
	if !errors.As(endErr, &refusedRPC) || refusedRPC.Code != cluster.CodeUnavailable {
		t.Fatalf("migration operation End with a voter down returned %v, want a fail-closed unavailable", endErr)
	}
	if !strings.Contains(refusedRPC.Message, "requires recovery and activation") {
		t.Fatalf("migration operation End refusal lost its recovery classification: %v", refusedRPC)
	}
	held, err := statusRPC.Status(ctx)
	if err != nil {
		t.Fatalf("migration status after the refused End: %v", err)
	}
	if held.Fence == nil || held.Fence.OperationToken != token || held.Operation == nil || *held.Operation != operation {
		t.Fatalf("refused operation End changed the applied hold: fence=%+v operation=%+v", held.Fence, held.Operation)
	}
	t.Logf("operation End with the killed replacement down failed closed; hold %s survived", operation.MigrationID)

	metaProcesses[replacementIndex] = start(fmt.Sprintf("meta-%d-hold-restarted", replacementIndex+1), metaArgs[replacementIndex]...)
	rejoinDeadline := time.Now().Add(30 * time.Second)
	var rejoined cm.Status
	for time.Now().Before(rejoinDeadline) && ctx.Err() == nil {
		leaderNow, leaderErr := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
		current, err := readMetaRuntimeStatus(ctx, metaURLs[replacementIndex], clientHTTP)
		if leaderErr == nil && err == nil {
			rejoined = current
			if leaderNow.Role == cm.Leader && current.VotingReady && current.LeaderID == leaderNow.NodeID &&
				current.Last >= leaderNow.Last && current.Applied >= leaderNow.Applied {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	leaderFinal, leaderErr := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
	if leaderErr != nil || !rejoined.VotingReady || rejoined.LeaderID != leaderFinal.NodeID ||
		rejoined.Last < leaderFinal.Last || rejoined.Applied < leaderFinal.Applied {
		t.Fatalf("restarted replacement did not rejoin the drained leader: rejoined=%+v leader=%+v leaderErr=%v ctx=%v",
			rejoined, leaderFinal, leaderErr, ctx.Err())
	}
	t.Logf("restarted meta-%d rejoined at term=%d leader=%q last=%d applied=%d",
		replacementIndex+1, rejoined.Term, rejoined.LeaderID, rejoined.Last, rejoined.Applied)
	waitDrainAbsent("restarted follower replay after exact End", metaURLs[followerIndex], followerDrain)

	ended, err := statusRPC.End(ctx, operation)
	if err != nil {
		t.Fatalf("end migration operation after drain End: %v", err)
	}
	if ended.Operation != nil || ended.Fence == nil || ended.Fence.MigrationID != operation.MigrationID || ended.Fence.OperationToken != "" {
		t.Fatalf("migration operation End did not leave the exact token-free fence: fence=%+v operation=%+v", ended.Fence, ended.Operation)
	}
	clearArgs := []string{"server", "migration-fence", "clear", "-c", emptyConfig, "--cluster-config", adminPath,
		"--server", metaURLs[old], "--migration-id", operation.MigrationID, "--timeout", "45s"}
	cleared := runMetaRestartCLI(t, ctx, root, temp, "hold-drain-clear", binary, clearArgs...)
	var clearResult cm.MigrationAdminResult
	if err := json.Unmarshal(cleared.stdout, &clearResult); err != nil {
		t.Fatalf("migration-fence clear CLI output is not canonical JSON: %v\n%s", err, cleared.stdout)
	}
	if clearResult.Fence != nil {
		t.Fatalf("exact fence clear returned a durable fence: %+v", clearResult.Fence)
	}
	reactivationDeadline := time.Now().Add(45 * time.Second)
	var reactivated cm.Status
	for time.Now().Before(reactivationDeadline) && ctx.Err() == nil {
		current, err := readMetaRuntimeStatus(ctx, metaURLs[old], clientHTTP)
		if err == nil {
			reactivated = current
			if current.Active && !current.Pending && current.Role == cm.Leader {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !reactivated.Active || reactivated.Pending || reactivated.Role != cm.Leader {
		t.Fatalf("drained member did not reactivate after the exact fence clear: %+v ctx=%v", reactivated, ctx.Err())
	}
	healthDeadline := time.Now().Add(30 * time.Second)
	var healthCode int
	for time.Now().Before(healthDeadline) && ctx.Err() == nil {
		response, err := clientHTTP.Get(metaURLs[old] + "/healthz")
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4<<10))
			_ = response.Body.Close()
			healthCode = response.StatusCode
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if healthCode != http.StatusOK {
		t.Fatalf("reactivated leader health=%d, want 200 ctx=%v", healthCode, ctx.Err())
	}
	reactivatedClient := dial(metaURLs[old])
	afterClear := metaRestartPayload("hold drain after clear", 32<<10)
	writeMetaRestartFile(t, ctx, reactivatedClient, "hold-after-clear.bin", afterClear)
	readMetaRestartFile(t, ctx, reactivatedClient, "hold-after-clear.bin", afterClear)
	readMetaRestartFile(t, ctx, reactivatedClient, "hold-baseline.bin", baseline)
	if err := reactivatedClient.Close(); err != nil {
		t.Fatalf("close reactivated client: %v", err)
	}
	t.Logf("drain raced back to serving after the rollback clear: meta-%d term=%d activation=%d health=200, new and pre-fence payloads read back", old+1, reactivated.Term, reactivated.Activation)
}

// waitFencedRetired waits until all three Meta members report the exact applied
// fence with serving retired, and returns their role/term summary.
func waitFencedRetired(t *testing.T, ctx context.Context, urls []string, processes []*metaRestartProcess, client *http.Client, migrationID string) string {
	t.Helper()
	deadline := time.Now().Add(40 * time.Second)
	var last string
	for time.Now().Before(deadline) && ctx.Err() == nil {
		parts := make([]string, 0, len(urls))
		retired := 0
		for i := range urls {
			if processes[i] != nil && processes[i].hasExited() {
				t.Fatalf("meta-%d exited while waiting for the fence: %v", i+1, processes[i].exitError())
			}
			status, err := readMetaRuntimeStatus(ctx, urls[i], client)
			if err != nil {
				parts = append(parts, fmt.Sprintf("meta-%d err=%v", i+1, err))
				continue
			}
			parts = append(parts, fmt.Sprintf("meta-%d role=%s term=%d active=%t applied=%d", i+1, status.Role, status.Term, status.Active, status.Applied))
			if !status.Active {
				retired++
			}
		}
		if retired == len(urls) {
			return strings.Join(parts, "; ")
		}
		last = strings.Join(parts, "; ")
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("three Meta did not retire serving under fence %s: %s ctx=%v", migrationID, last, ctx.Err())
	return ""
}
