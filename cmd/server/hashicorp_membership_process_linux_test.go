//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestMetaHashiCorpMembershipRealProcess exercises the product ELF across four
// Meta processes: initial three-voter bootstrap from plan revision 1, join and
// AddVoter of meta-4, online plan revision 2 installation on every survivor
// through the admin RPC (no process restart), RemoveServer of meta-3, then
// SIGKILL of the leader with writes before and after. With
// CPFS_META_MEMBERSHIP_APPROVAL=1 it also proves that a two-principal token
// issued by the old leader is rejected by both the replacement and the
// restarted old process, because approval state is process-local. The staged
// plan only authorizes changes; every voter set is read back from the Raft
// configuration log. This is same-host loopback evidence, not a cross-machine
// or power-loss qualification.
func TestMetaHashiCorpMembershipRealProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_MEMBERSHIP_PROCESS=1 for the HashiCorp membership lifecycle gate")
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
	if info, statErr := os.Stat(binary); statErr != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		if statErr != nil {
			t.Fatalf("stat product binary: %v", statErr)
		}
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_HASHICORP_MEMBERSHIP_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-membership-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_MEMBERSHIP_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained HashiCorp membership artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove process artifacts: %v", err)
		}
	})

	reserve := func() string {
		t.Helper()
		// Port zero hands out addresses from the ephemeral range. Another
		// loopback connection in this fixture can claim the probe-close gap and
		// make a later Raft listener fail with EADDRINUSE. Keep every child
		// endpoint in the owned non-ephemeral range and hold the claim until the
		// process cleanup has run.
		return backupFreeAddress(t)
	}
	const metaCount = 4
	metaAddresses := make([]string, metaCount)
	dataAddresses := make([]string, 3)
	hashicorpAddresses := make([]string, metaCount)
	for i := 0; i < metaCount; i++ {
		metaAddresses[i] = reserve()
		hashicorpAddresses[i] = reserve()
	}
	for i := range dataAddresses {
		dataAddresses[i] = reserve()
	}
	gatewayURL := "http://" + reserve()
	t.Logf("HashiCorp membership process endpoints http=%v hashicorp=%v", metaAddresses, hashicorpAddresses)

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, metaCount)
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))

	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	adminConfig := load("admin")
	identity := load("client")
	approvalMode := os.Getenv("CPFS_META_MEMBERSHIP_APPROVAL") == "1"
	var adminBConfig cluster.Config
	if approvalMode {
		adminBConfig = addSecondMetaAdminIdentity(t, credentials, metaCount)
	}

	ids := make([]string, metaCount)
	tlsNames := make([]string, metaCount)
	for i := range ids {
		ids[i] = fmt.Sprintf("meta-%d", i+1)
		tlsNames[i] = ids[i]
	}
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), tlsNames)
	memberPins := make(map[string]string, metaCount)
	hashicorpMembers := make([]string, 0, metaCount)
	for i := range ids {
		memberPins[ids[i]] = tlsFixture.pins[ids[i]]
		hashicorpMembers = append(hashicorpMembers, ids[i]+"@"+hashicorpAddresses[i])
	}
	bootstrap := make([]hashicorpraft.Member, 3)
	for i := 0; i < 3; i++ {
		bootstrap[i] = hashicorpraft.Member{ID: ids[i], Address: hashicorpAddresses[i]}
	}
	target := make([]hashicorpraft.Member, 0, metaCount)
	for i := range ids {
		target = append(target, hashicorpraft.Member{ID: ids[i], Address: hashicorpAddresses[i]})
	}
	planDir := filepath.Join(root, "membership-plan")
	if err := os.MkdirAll(planDir, 0o700); err != nil {
		t.Fatal(err)
	}
	planFile := filepath.Join(planDir, "membership-plan.json")
	runMembershipPlanCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 1, "",
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec(target), memberPins, planFile)

	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		p := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, p)
		return p
	}
	metaArgs := make([][]string, metaCount)
	metaProcesses := make([]*metaRestartProcess, metaCount)
	auditPaths := make([]string, metaCount)
	startMeta := func(index int, plan string, join bool) {
		t.Helper()
		name := ids[index]
		state := filepath.Join(root, name)
		auditPaths[index] = filepath.Join(root, name+"-audit.jsonl")
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaAddresses[index], "--advertise", "http://" + metaAddresses[index], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false", "--gw", gatewayURL,
			"--consensus-engine", "hashicorp-raft", "--hashicorp-bind", hashicorpAddresses[index], "--hashicorp-advertise", hashicorpAddresses[index],
			"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[index],
			"--hashicorp-private-key-file", tlsFixture.keyFiles[index], "--hashicorp-server-name", "127.0.0.1",
			"--hashicorp-members", strings.Join(hashicorpMembers[:3], ","),
			"--hashicorp-peer-certificates", strings.Join(hashicorpPins(tlsFixture, ids), ","),
			"--hashicorp-membership-plan", plan,
			"--audit-log", auditPaths[index],
		}
		if join {
			args = append(args, "--hashicorp-join-existing")
		}
		if approvalMode {
			args = append(args, "--membership-approval", "required")
		}
		metaArgs[index] = args
		metaProcesses[index] = start(name, args...)
	}
	startMeta(0, planFile, false)
	startMeta(1, planFile, false)
	startMeta(2, planFile, false)
	startMeta(3, planFile, true)

	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataAddresses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name, "server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataAddresses[i], "--advertise", "http://"+dataAddresses[i], "--directory", filepath.Join(root, name),
			"--heartbeat", "100ms", "--request-timeout", "30s", "--meta-server", "http://"+metaAddresses[0])
	}
	for i := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], dataProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()

	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses[:3], metaProcesses[:3], clientHTTP)
	if leader.index == 3 {
		t.Fatalf("unexpected leader from join-only meta-4 before AddVoter: %+v", leader.status)
	}
	membershipExpectFailure := func(index int, method string, request any, want string) {
		t.Helper()
		endpoint, err := clusterruntime.ControlEndpoint("http://" + metaAddresses[index])
		if err != nil {
			t.Fatal(err)
		}
		rpc, err := cluster.DialRPC(ctx, endpoint, adminConfig.RPCConfig())
		if err != nil {
			t.Fatalf("dial membership control: %v", err)
		}
		defer rpc.Close()
		var result metaAuthorityMembershipResult
		err = rpc.Call(ctx, method, request, &result)
		if err == nil {
			t.Fatalf("%s unexpectedly succeeded: %+v", method, result)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%s err=%v, want %q", method, err, want)
		}
	}
	approve := func(index int, action, planDigest, target, evidence string) string {
		t.Helper()
		if !approvalMode {
			return ""
		}
		endpoint, err := clusterruntime.ControlEndpoint("http://" + metaAddresses[index])
		if err != nil {
			t.Fatal(err)
		}
		call := func(cfg cluster.Config, wantPending bool) metaAuthorityApprovalResult {
			t.Helper()
			rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
			if err != nil {
				t.Fatalf("dial membership approval: %v", err)
			}
			defer rpc.Close()
			var result metaAuthorityApprovalResult
			if err := rpc.Call(ctx, "authority.membership.approve", metaAuthorityApprovalRequest{
				Action: action, PlanDigest: planDigest, Target: target, EvidenceDigest: evidence,
			}, &result); err != nil {
				t.Fatalf("approve %s on meta-%d: %v", action, index+1, err)
			}
			if result.Pending != wantPending {
				t.Fatalf("approve %s pending=%v, want %v", action, result.Pending, wantPending)
			}
			return result
		}
		call(adminConfig, true)
		token := call(adminBConfig, false).Token
		if token == "" {
			t.Fatalf("approve %s returned no token", action)
		}
		return token
	}
	installPlan := func(index int, plan hashicorpraft.MembershipPlan, path string) metaAuthorityMembershipResult {
		t.Helper()
		token := approve(index, metaApprovalActionPlan, plan.Digest, "", "")
		return runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[index],
			"plan", "", "", path, token, fmt.Sprintf("membership-cli-plan-r%d-meta-%d", plan.Revision, index+1))
	}
	transferLeadership := func(source int, target, planPath string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for attempt := 1; ; attempt++ {
			token := approve(source, metaApprovalActionTransfer, "", target, "")
			if _, err := runMembershipCLIUnchecked(t, ctx, root, temp, binary, "http://"+metaAddresses[source],
				"transfer", target, "", planPath, token,
				fmt.Sprintf("membership-cli-transfer-%s-attempt-%d", target, attempt)); err != nil {
				// TimeoutNow may close the initiating RPC after the transfer
				// has already been armed. Retry only after re-observing the
				// source as leader and obtaining a fresh bound approval.
				t.Logf("leadership transfer to %s attempt %d ended ambiguously: %v", target, attempt, err)
			}
			observed := time.Now().Add(4 * time.Second)
			for time.Now().Before(observed) && time.Now().Before(deadline) {
				sourceStatus, sourceErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[source], clientHTTP)
				if sourceErr == nil && sourceStatus.LeaderID != "" && sourceStatus.LeaderID != ids[source] {
					return
				}
				for index := range metaAddresses {
					if index == source || metaProcesses[index] == nil {
						continue
					}
					status, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[index], clientHTTP)
					if err == nil && status.NodeID == target && status.LeaderID == target && status.Ready {
						return
					}
				}
				time.Sleep(50 * time.Millisecond)
			}
			sourceStatus, sourceErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[source], clientHTTP)
			if sourceErr == nil && (sourceStatus.LeaderID == "" || sourceStatus.LeaderID != ids[source]) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("leadership transfer from %s to %s did not step down after %d attempts: sourceStatus=%+v err=%v",
					ids[source], target, attempt, sourceStatus, sourceErr)
			}
		}
	}
	before := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[leader.index],
		"status", "", "", "", "", "membership-cli-status-before")
	if len(before.Members) != 3 {
		t.Fatalf("initial committed membership = %+v, want 3 bootstrap voters", before.Members)
	}
	addRequest := metaAuthorityMembershipRequest{ID: ids[3], Address: hashicorpAddresses[3]}
	addRequest.ApprovalToken = approve(leader.index, metaApprovalActionAdd, "", addRequest.ID+"@"+addRequest.Address, "")
	added := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[leader.index],
		"add", addRequest.ID, addRequest.Address, planFile, addRequest.ApprovalToken, "membership-cli-add-meta-4")
	if len(added.Members) != 4 {
		t.Fatalf("membership after AddVoter = %+v, want 4 voters", added.Members)
	}

	// Plan revision 2 removes meta-3. Build it into a separate file before the
	// leader kill so a real approval token can be issued by the old leader and
	// then presented to the replacement. The store is process-local by design:
	// leader change and process restart must both invalidate the token and force
	// re-approval. Keeping revision 1 at planFile also means a restarted voter
	// cannot accidentally load the narrower successor as its startup plan.
	plan2Pins := map[string]string{ids[0]: memberPins[ids[0]], ids[1]: memberPins[ids[1]], ids[3]: memberPins[ids[3]]}
	plan2File := filepath.Join(planDir, "membership-plan-r2.json")
	runMembershipPlanCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 2, planFile,
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec([]hashicorpraft.Member{target[0], target[1], target[3]}), plan2Pins, plan2File)
	rawPlan2, err := os.ReadFile(plan2File)
	if err != nil {
		t.Fatalf("read plan revision 2: %v", err)
	}
	var plan2 hashicorpraft.MembershipPlan
	if err := json.Unmarshal(rawPlan2, &plan2); err != nil {
		t.Fatalf("decode plan revision 2: %v", err)
	}
	stalePlanToken := ""
	if approvalMode {
		stalePlanToken = approve(leader.index, metaApprovalActionPlan, plan2.Digest, "", "")
		if stalePlanToken == "" {
			t.Fatal("old leader issued no plan approval token")
		}
	}

	client := dialMetaFilesClient(t, ctx, metaAddresses, clientHTTP, identity)
	baseline := metaRestartPayload("hashicorp membership four voters", 1<<15)
	writeMetaRestartFile(t, ctx, client, "four-voters.bin", baseline)
	readMetaRestartFile(t, ctx, client, "four-voters.bin", baseline)
	_ = client.Close()

	// Dynamic membership + direct/session fencing: after meta-4 is a committed
	// voter, hold a real direct writer lease with an uncommitted RF3 publish,
	// SIGKILL the current leader, and require the replacement leader to fence
	// the old session before its TTL while accepting the exact replacement
	// mapping. This is still same-host process evidence.
	directRoot := filepath.Join(root, "direct-session")
	if err := os.MkdirAll(directRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	paused := prepareHashiCorpPausedWriter(t, ctx, "http://"+metaAddresses[leader.index], credentials, directRoot, clientHTTP)
	oldLeader := leader.index
	metaProcesses[oldLeader].killNine(t)
	metaProcesses[oldLeader] = nil
	replacement := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, oldLeader)
	waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddresses[replacement.index], metaProcesses[replacement.index])
	if approvalMode {
		membershipExpectFailure(replacement.index, "authority.membership.plan",
			metaAuthorityMembershipPlanRequest{Plan: plan2, ApprovalToken: stalePlanToken}, "unknown or already used")
		if state := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[replacement.index],
			"status", "", "", "", "", "membership-cli-status-replacement"); state.PlanRevision != 1 {
			t.Fatalf("stale approval changed replacement plan revision to %d, want 1", state.PlanRevision)
		}
		t.Logf("old-leader approval token rejected by replacement meta-%d before plan revision changed", replacement.index+1)
	}
	paused.assertOldSessionFenced(t, ctx, "http://"+metaAddresses[replacement.index])
	paused.assertReplacement(t, ctx, "http://"+metaAddresses[replacement.index])
	metaProcesses[oldLeader] = start(fmt.Sprintf("meta-%d-direct-restart", oldLeader+1), metaArgs[oldLeader]...)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[oldLeader], metaProcesses[oldLeader], replacement.status, clientHTTP)
	if approvalMode {
		membershipExpectFailure(oldLeader, "authority.membership.plan",
			metaAuthorityMembershipPlanRequest{Plan: plan2, ApprovalToken: stalePlanToken}, "unknown or already used")
		t.Logf("old-leader approval token still rejected after meta-%d restart and catch-up", oldLeader+1)
	}
	leader = replacement

	// Plan revision 2 removes meta-3. It was built before the leader kill for the
	// stale-token negative; install it online on the three survivors through the
	// authenticated admin RPC. meta-3 keeps running on revision 1 until the Raft
	// configuration log removes it, which proves the plan is authorization rather
	// than membership truth.
	leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if leader.index != 2 {
		transferLeadership(leader.index, ids[2], planFile)
		leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
		if leader.index != 2 {
			t.Fatalf("leadership transfer selected meta-%d, want meta-3 for the self-removal drill", leader.index+1)
		}
		t.Logf("meta-3 became leader through the authenticated transfer RPC before self-removal")
	}
	for _, index := range []int{0, 1, 3} {
		installed := installPlan(index, plan2, plan2File)
		if installed.PlanRevision != 2 || installed.PlanDigest != plan2.Digest || installed.PlanMemberCount != 3 {
			t.Fatalf("meta-%d online plan install = %+v, want revision 2 digest %s with 3 members", index+1, installed, plan2.Digest)
		}
	}
	leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if leader.index != 2 {
		t.Fatalf("removal target meta-3 is not the live leader before its own removal: meta-%d", leader.index+1)
	}
	// Decommission the live leader through the operator sequence: transfer
	// leadership away first, then let the newly elected survivor commit
	// RemoveServer. The old process keeps its revision-1 plan until it is
	// stopped, but it must not retain leadership or advance the removed config.
	transferLeadership(2, ids[0], plan2File)
	leader = waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, 2)
	if oldStatus, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[2], clientHTTP); err != nil || oldStatus.LeaderID == ids[2] {
		t.Fatalf("former live leader meta-3 retained leadership after transfer: status=%+v err=%v", oldStatus, err)
	}
	removeRequest := metaAuthorityMembershipRequest{ID: ids[2]}
	removeRequest.ApprovalToken = approve(leader.index, metaApprovalActionRemove, "", ids[2], "")
	removed := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[leader.index],
		"remove", removeRequest.ID, "", plan2File, removeRequest.ApprovalToken, "membership-cli-remove-meta-3")
	if len(removed.Members) != 3 {
		t.Fatalf("membership after RemoveServer = %+v, want 3 voters", removed.Members)
	}
	for _, member := range removed.Members {
		if member.ID == ids[2] {
			t.Fatalf("removed member %s remains in committed configuration: %+v", ids[2], removed.Members)
		}
	}
	if metaProcesses[2] != nil {
		metaProcesses[2].terminate(t)
		metaProcesses[2] = nil
	}

	// A product write must still commit through the reduced voter set.
	client = dialMetaFilesClient(t, ctx, metaAddresses, clientHTTP, identity)
	afterRemove := metaRestartPayload("hashicorp membership after remove", 1<<15)
	writeMetaRestartFile(t, ctx, client, "after-remove.bin", afterRemove)
	readMetaRestartFile(t, ctx, client, "after-remove.bin", afterRemove)
	_ = client.Close()

	leader = waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, 2)
	finalOldLeader := leader.index
	metaProcesses[finalOldLeader].killNine(t)
	metaProcesses[finalOldLeader] = nil
	finalNewLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, 2)
	if finalNewLeader.index == finalOldLeader || finalNewLeader.index == 2 {
		t.Fatalf("unexpected leader after SIGKILL of %d: %+v", finalOldLeader, finalNewLeader.status)
	}
	client = dialMetaFilesClient(t, ctx, metaAddresses, clientHTTP, identity)
	afterKill := metaRestartPayload("hashicorp membership after leader SIGKILL", 1<<15)
	writeMetaRestartFile(t, ctx, client, "after-kill.bin", afterKill)
	readMetaRestartFile(t, ctx, client, "after-kill.bin", afterKill)
	_ = client.Close()

	// The survivors installed revision 2 before the kill; a same-root restart
	// must present that exact plan, not the bootstrap revision 1 file still
	// kept at planFile for the pre-successor restarts above.
	restarted := start(fmt.Sprintf("meta-%d-restarted", finalOldLeader+1),
		replaceMembershipPlanArgument(metaArgs[finalOldLeader], plan2File)...)
	metaProcesses[finalOldLeader] = restarted
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[finalOldLeader], restarted, finalNewLeader.status, clientHTTP)

	final := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[finalNewLeader.index],
		"status", "", "", "", "", "membership-cli-status-final")
	if len(final.Members) != 3 {
		t.Fatalf("final membership = %+v, want the three surviving voters", final.Members)
	}

	// Certificate rotation is deliberately a separate per-process operation.
	// Publish one old+new v2 plan, install it on every survivor, rotate each
	// leaf through the admin RPC, then close the overlap to new-only and prove a
	// leader kill plus same-root restart uses only the replacement leaf.
	survivors := []int{0, 1, 3}
	rotationDir := filepath.Join(root, "certificate-rotation")
	if err := os.MkdirAll(rotationDir, 0o700); err != nil {
		t.Fatal(err)
	}
	survivorMembers := make([]hashicorpraft.Member, 0, len(survivors))
	sets := make(map[string][]string, len(survivors))
	newCertFiles := make(map[int]string, len(survivors))
	newKeyFiles := make(map[int]string, len(survivors))
	newPins := make(map[string]string, len(survivors))
	for _, index := range survivors {
		survivorMembers = append(survivorMembers, hashicorpraft.Member{ID: ids[index], Address: hashicorpAddresses[index]})
		certFile, keyFile, pin := writeMetaHashiCorpLeaf(t, rotationDir, ids[index], tlsFixture.caTemplate, tlsFixture.caKey)
		newCertFiles[index], newKeyFiles[index], newPins[ids[index]] = certFile, keyFile, pin
		sets[ids[index]] = []string{memberPins[ids[index]], pin}
	}
	setsPath := filepath.Join(rotationDir, "old-new.json")
	setsBody, err := json.Marshal(sets)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(setsPath, setsBody, 0o600); err != nil {
		t.Fatal(err)
	}
	plan3File := filepath.Join(rotationDir, "membership-plan-r3.json")
	runMembershipPlanCertificateSetsCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 3, plan2File,
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec(survivorMembers), setsPath, plan3File)
	var plan3 hashicorpraft.MembershipPlan
	rawPlan3, err := os.ReadFile(plan3File)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawPlan3, &plan3); err != nil {
		t.Fatal(err)
	}
	for _, index := range survivors {
		installed := installPlan(index, plan3, plan3File)
		if installed.PlanRevision != 3 || installed.PlanDigest != plan3.Digest {
			t.Fatalf("meta-%d rotation plan install = %+v, want revision 3 digest %s", index+1, installed, plan3.Digest)
		}
	}
	for _, index := range survivors {
		certificateToken := approve(index, metaApprovalActionCertificate, plan3.Digest, "", newPins[ids[index]])
		result := runMembershipCertificateCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "admin.json"),
			"http://"+metaAddresses[index], newCertFiles[index], newKeyFiles[index], plan3File, certificateToken, fmt.Sprintf("membership-certificate-%d", index+1))
		if result.CertificateFingerprint != newPins[ids[index]] || result.PlanRevision != 3 {
			t.Fatalf("meta-%d certificate rotation = %+v, want fingerprint %s and plan 3", index+1, result, newPins[ids[index]])
		}
		// A same-root restart reads these paths. Replacing them only after the
		// live atomic swap proves the disk side of the operator procedure too.
		replaceFileAtomically(t, tlsFixture.certFiles[index], newCertFiles[index])
		replaceFileAtomically(t, tlsFixture.keyFiles[index], newKeyFiles[index])
	}
	client = dialMetaFilesClient(t, ctx, metaAddresses, clientHTTP, identity)
	afterRotation := metaRestartPayload("hashicorp membership after certificate rotation", 1<<15)
	writeMetaRestartFile(t, ctx, client, "after-certificate-rotation.bin", afterRotation)
	readMetaRestartFile(t, ctx, client, "after-certificate-rotation.bin", afterRotation)
	_ = client.Close()

	finalSets := make(map[string][]string, len(survivors))
	for _, index := range survivors {
		finalSets[ids[index]] = []string{newPins[ids[index]]}
	}
	finalSetsPath := filepath.Join(rotationDir, "new-only.json")
	finalSetsBody, err := json.Marshal(finalSets)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(finalSetsPath, finalSetsBody, 0o600); err != nil {
		t.Fatal(err)
	}
	plan4File := filepath.Join(rotationDir, "membership-plan-r4.json")
	runMembershipPlanCertificateSetsCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 4, plan3File,
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec(survivorMembers), finalSetsPath, plan4File)
	var plan4 hashicorpraft.MembershipPlan
	rawPlan4, err := os.ReadFile(plan4File)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawPlan4, &plan4); err != nil {
		t.Fatal(err)
	}
	for _, index := range survivors {
		installed := installPlan(index, plan4, plan4File)
		if installed.PlanRevision != 4 || installed.PlanDigest != plan4.Digest || installed.PlanMemberCount != 3 {
			t.Fatalf("meta-%d new-only plan install = %+v, want revision 4 digest %s", index+1, installed, plan4.Digest)
		}
	}
	rotationLeader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if rotationLeader.index == 2 {
		t.Fatalf("removed meta-3 unexpectedly led certificate rotation")
	}
	killedAfterRotation := rotationLeader.index
	metaProcesses[killedAfterRotation].killNine(t)
	metaProcesses[killedAfterRotation] = nil
	afterRotationLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, 2)
	waitMetaRestartProcessHealth(t, ctx, "http://"+metaAddresses[afterRotationLeader.index], metaProcesses[afterRotationLeader.index])
	client = dialMetaFilesClient(t, ctx, metaAddresses, clientHTTP, identity)
	afterNewOnlyKill := metaRestartPayload("hashicorp membership after new-only certificate leader kill", 1<<15)
	writeMetaRestartFile(t, ctx, client, "after-new-only-kill.bin", afterNewOnlyKill)
	readMetaRestartFile(t, ctx, client, "after-new-only-kill.bin", afterNewOnlyKill)
	_ = client.Close()
	rotationRestartArgs := replaceMembershipPlanArgument(metaArgs[killedAfterRotation], plan4File)
	restartedAfterRotation := start(fmt.Sprintf("meta-%d-certificate-restarted", killedAfterRotation+1), rotationRestartArgs...)
	metaProcesses[killedAfterRotation] = restartedAfterRotation
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[killedAfterRotation], restartedAfterRotation, afterRotationLeader.status, clientHTTP)
	finalAfterRotation := runMembershipCLI(t, ctx, root, temp, binary, "http://"+metaAddresses[afterRotationLeader.index],
		"status", "", "", "", "", "membership-cli-status-after-rotation")
	if len(finalAfterRotation.Members) != 3 || finalAfterRotation.PlanRevision != 4 {
		t.Fatalf("post-rotation membership = %+v, want 3 voters on plan revision 4", finalAfterRotation)
	}
	audited := map[string]int{}
	for _, path := range auditPaths {
		for _, event := range readMetaAuditEvents(t, path) {
			if event.Phase == "end" && event.Outcome == "ok" {
				audited[event.Method]++
			}
		}
	}
	requiredAudit := []string{
		"authority.membership.plan", "authority.membership.add",
		"authority.membership.remove", "authority.membership.transfer", "authority.membership.certificate",
	}
	if approvalMode {
		requiredAudit = append(requiredAudit, "authority.membership.approve")
	}
	for _, method := range requiredAudit {
		if audited[method] == 0 {
			t.Fatalf("missing successful %s audit event across Meta processes: %+v", method, audited)
		}
	}
	t.Logf("membership admin audit events: %+v", audited)
}

func runMembershipPlanCLI(t *testing.T, ctx context.Context, root, temp, binary, configPath string, revision uint64, previous, bootstrap, members string, pins map[string]string, out string) {
	t.Helper()
	args := []string{"server", "membership-plan", "--cluster-config", configPath,
		"--revision", strconv.FormatUint(revision, 10), "--bootstrap", bootstrap, "--members", members, "--out", out}
	if previous != "" {
		args = append(args, "--previous", previous)
	}
	if len(pins) != 0 {
		ids := make([]string, 0, len(pins))
		for id := range pins {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		parts := make([]string, 0, len(ids))
		for _, id := range ids {
			parts = append(parts, id+"="+pins[id])
		}
		args = append(args, "--peer-certificates", strings.Join(parts, ","))
	}
	result := runMetaRestartCLI(t, ctx, root, temp, fmt.Sprintf("membership-plan-%d", revision), binary, args...)
	t.Logf("membership plan r%d: %s", revision, strings.TrimSpace(string(result.stdout)))
}

func runMembershipCLI(t *testing.T, ctx context.Context, root, temp, binary, server, action, id, address, plan, approvalToken, label string) metaAuthorityMembershipResult {
	t.Helper()
	result := runMetaRestartCLI(t, ctx, root, temp, label, binary,
		membershipCLIArgs(root, server, action, id, address, plan, approvalToken)...)
	var decoded metaAuthorityMembershipResult
	if err := json.Unmarshal(result.stdout, &decoded); err != nil {
		t.Fatalf("decode %s response: %v\n%s", label, err, result.stdout)
	}
	return decoded
}

func runMembershipCLIUnchecked(t *testing.T, ctx context.Context, root, temp, binary, server, action, id, address, plan, approvalToken, label string) (metaAuthorityMembershipResult, error) {
	t.Helper()
	commandCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	command := exec.CommandContext(commandCtx, binary,
		membershipCLIArgs(root, server, action, id, address, plan, approvalToken)...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	var stdout, stderr bytes.Buffer
	command.Stdout, command.Stderr = &stdout, &stderr
	err := command.Run()
	if stderr.Len() > 0 {
		t.Logf("%s stderr: %s", label, strings.TrimSpace(stderr.String()))
	}
	if err != nil {
		return metaAuthorityMembershipResult{}, fmt.Errorf("%w: stdout=%q stderr=%q", err, strings.TrimSpace(stdout.String()), strings.TrimSpace(stderr.String()))
	}
	var decoded metaAuthorityMembershipResult
	if err := json.Unmarshal(stdout.Bytes(), &decoded); err != nil {
		return metaAuthorityMembershipResult{}, fmt.Errorf("decode %s response: %w stdout=%q", label, err, stdout.String())
	}
	return decoded, nil
}

func membershipCLIArgs(root, server, action, id, address, plan, approvalToken string) []string {
	args := []string{"server", "membership", action,
		"--cluster-config", filepath.Join(root, "credentials", "admin.json"),
		"--server", server}
	if id != "" {
		args = append(args, "--id", id)
	}
	if address != "" {
		args = append(args, "--address", address)
	}
	if plan != "" {
		args = append(args, "--plan", plan)
	}
	if approvalToken != "" {
		args = append(args, "--approval-token", approvalToken)
	}
	return args
}

func runMembershipPlanCertificateSetsCLI(t *testing.T, ctx context.Context, root, temp, binary, configPath string, revision uint64, previous, bootstrap, members, setsPath, out string) {
	t.Helper()
	args := []string{"server", "membership-plan", "--cluster-config", configPath,
		"--revision", strconv.FormatUint(revision, 10), "--bootstrap", bootstrap, "--members", members, "--peer-certificate-sets", setsPath, "--out", out}
	if previous != "" {
		args = append(args, "--previous", previous)
	}
	result := runMetaRestartCLI(t, ctx, root, temp, fmt.Sprintf("membership-plan-certificate-%d", revision), binary, args...)
	t.Logf("membership certificate plan r%d: %s", revision, strings.TrimSpace(string(result.stdout)))
}

func runMembershipCertificateCLI(t *testing.T, ctx context.Context, root, temp, binary, configPath, server, certFile, keyFile, planFile, approvalToken, label string) metaAuthorityMembershipResult {
	t.Helper()
	args := []string{"server", "membership-certificate",
		"--cluster-config", configPath, "--server", server, "--certificate", certFile, "--private-key", keyFile, "--plan", planFile}
	if approvalToken != "" {
		args = append(args, "--approval-token", approvalToken)
	}
	result := runMetaRestartCLI(t, ctx, root, temp, label, binary, args...)
	var decoded metaAuthorityMembershipResult
	if err := json.Unmarshal(result.stdout, &decoded); err != nil {
		t.Fatalf("decode %s response: %v\n%s", label, err, result.stdout)
	}
	return decoded
}

func addSecondMetaAdminIdentity(t *testing.T, credentials string, count int) cluster.Config {
	t.Helper()
	accessKey, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	secret, err := cluster.NewSecret()
	if err != nil {
		t.Fatal(err)
	}
	var admin cluster.Config
	for i := 1; i <= count; i++ {
		path := filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i))
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatalf("load %s: %v", path, err)
		}
		if cfg.Identities == nil {
			cfg.Identities = make(map[string]cluster.Identity)
		}
		cfg.Identities[accessKey] = cluster.Identity{Principal: "admin-b", SecretAccessKey: secret, Roles: []string{"admin"}}
		raw, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		if i == 1 {
			admin = cfg
		}
	}
	admin.Role = "admin"
	admin.AccessKeyID = accessKey
	admin.SecretAccessKey = secret
	raw, err := json.MarshalIndent(admin, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(credentials, "admin-b.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return admin
}

func replaceFileAtomically(t *testing.T, destination, source string) {
	t.Helper()
	body, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	temp, err := os.CreateTemp(filepath.Dir(destination), ".replace-")
	if err != nil {
		t.Fatal(err)
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := temp.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := temp.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := temp.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tempName, destination); err != nil {
		t.Fatal(err)
	}
}

func replaceMembershipPlanArgument(args []string, plan string) []string {
	result := append([]string(nil), args...)
	for index := 0; index+1 < len(result); index++ {
		if result[index] == "--hashicorp-membership-plan" {
			result[index+1] = plan
		}
		if result[index] == "--hashicorp-peer-certificates" {
			// The version 2 plan is the authoritative pin source after the
			// new-only close. Keeping the original single-pin flag would make
			// raft.go reject the restart because that old pin is intentionally
			// absent from the plan.
			result = append(result[:index], result[index+2:]...)
			index--
		}
	}
	return result
}

func hashicorpVoterSpec(members []hashicorpraft.Member) string {
	parts := make([]string, 0, len(members))
	for _, member := range members {
		parts = append(parts, member.ID+"@"+member.Address)
	}
	return strings.Join(parts, ",")
}

func hashicorpPins(fixture metaHashiCorpTLS, ids []string) []string {
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		result = append(result, id+"="+fixture.pins[id])
	}
	return result
}

func dialMetaFilesClient(t *testing.T, ctx context.Context, addresses []string, clientHTTP *http.Client, identity cluster.Config) *clusterfs.Client {
	t.Helper()
	var last error
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		for _, address := range addresses {
			dialCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{Server: "http://" + address, DataRoute: "direct", HTTPClient: clientHTTP,
				ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
			stop()
			if err == nil {
				return client
			}
			last = err
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("dial Meta files service: %v", last)
	return nil
}
