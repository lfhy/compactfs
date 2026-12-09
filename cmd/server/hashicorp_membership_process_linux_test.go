//go:build linux

package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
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
// SIGKILL of the leader with writes before and after. The staged plan only
// authorizes changes; every voter set is read back from the Raft configuration
// log. This is same-host loopback evidence, not a cross-machine or power-loss
// qualification.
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
	startMeta := func(index int, plan string, join bool) {
		t.Helper()
		name := ids[index]
		state := filepath.Join(root, name)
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
		}
		if join {
			args = append(args, "--hashicorp-join-existing")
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
	membership := func(index int, method string, request any) metaAuthorityMembershipResult {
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
		if err := rpc.Call(ctx, method, request, &result); err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		return result
	}
	before := membership(leader.index, "authority.membership.config", struct{}{})
	if len(before.Members) != 3 {
		t.Fatalf("initial committed membership = %+v, want 3 bootstrap voters", before.Members)
	}
	added := membership(leader.index, "authority.membership.add", metaAuthorityMembershipRequest{ID: ids[3], Address: hashicorpAddresses[3]})
	if len(added.Members) != 4 {
		t.Fatalf("membership after AddVoter = %+v, want 4 voters", added.Members)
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
	paused.assertOldSessionFenced(t, ctx, "http://"+metaAddresses[replacement.index])
	paused.assertReplacement(t, ctx, "http://"+metaAddresses[replacement.index])
	metaProcesses[oldLeader] = start(fmt.Sprintf("meta-%d-direct-restart", oldLeader+1), metaArgs[oldLeader]...)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[oldLeader], metaProcesses[oldLeader], replacement.status, clientHTTP)
	leader = replacement

	// Plan revision 2 removes meta-3. Install it online on the three survivors
	// through the authenticated admin RPC; no process restarts. meta-3 keeps
	// running on revision 1 until the Raft configuration log removes it, which
	// proves the plan is authorization rather than membership truth.
	plan2Pins := map[string]string{ids[0]: memberPins[ids[0]], ids[1]: memberPins[ids[1]], ids[3]: memberPins[ids[3]]}
	runMembershipPlanCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 2, planFile,
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec([]hashicorpraft.Member{target[0], target[1], target[3]}), plan2Pins, planFile)
	rawPlan2, err := os.ReadFile(planFile)
	if err != nil {
		t.Fatalf("read plan revision 2: %v", err)
	}
	var plan2 hashicorpraft.MembershipPlan
	if err := json.Unmarshal(rawPlan2, &plan2); err != nil {
		t.Fatalf("decode plan revision 2: %v", err)
	}
	for _, index := range []int{0, 1, 3} {
		installed := membership(index, "authority.membership.plan", metaAuthorityMembershipPlanRequest{Plan: plan2})
		if installed.PlanRevision != 2 || installed.PlanDigest != plan2.Digest || installed.PlanMemberCount != 3 {
			t.Fatalf("meta-%d online plan install = %+v, want revision 2 digest %s with 3 members", index+1, installed, plan2.Digest)
		}
	}
	leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if leader.index == 2 {
		// A leader cannot reliably remove itself in this fixture; stop meta-3
		// first so a survivor that has already installed plan revision 2 can
		// commit the configuration change. Every survivor still proves the
		// online plan install above.
		metaProcesses[2].terminate(t)
		metaProcesses[2] = nil
		leader = waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, 2)
	}
	removed := membership(leader.index, "authority.membership.remove", metaAuthorityMembershipRequest{ID: ids[2]})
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

	restarted := start(fmt.Sprintf("meta-%d-restarted", finalOldLeader+1), metaArgs[finalOldLeader]...)
	metaProcesses[finalOldLeader] = restarted
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[finalOldLeader], restarted, finalNewLeader.status, clientHTTP)

	final := membership(finalNewLeader.index, "authority.membership.config", struct{}{})
	if len(final.Members) != 3 {
		t.Fatalf("final membership = %+v, want the three surviving voters", final.Members)
	}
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
