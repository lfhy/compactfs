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
	"strconv"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestMetaHashiCorpMembershipIptablesNetNS combines the real four-process
// HashiCorp membership lane with Linux netns/veth plus per-namespace iptables
// Raft-port isolation:
//
//   - while one bootstrap follower's Raft ports are dropped, the leader plus the
//     other follower still commit AddVoter(meta-4); the isolated follower cannot
//     serve membership state (the control RPC is leader-gated) and does not
//     advance its cut;
//   - after restoring the follower, its applied cut catches up to the
//     four-voter configuration without a restart;
//   - plan revision 2 is installed on every survivor, then one non-leader,
//     non-meta-0 bootstrap voter is isolated again and RemoveServer commits
//     through the remaining three voters; the isolated process keeps no
//     leadership and no applied progress, and the survivors keep serving writes;
//   - re-adding the removed member fails closed because revision 2 no longer
//     plans it, and the operator decommissions the stale process before the
//     survivors are required to converge.
//
// The HTTP endpoints stay reachable while only the independent Raft ports are
// dropped, which proves transport-level partition rather than process death.
// This is same-host namespace/firewall evidence; it is not a cross-host,
// power-loss, long-partition or formal-performance qualification.
func TestMetaHashiCorpMembershipIptablesNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_MEMBERSHIP_IPTABLES_NETNS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_MEMBERSHIP_IPTABLES_NETNS=1 for the partitioned membership gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("partitioned membership gate requires root")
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
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_HASHICORP_MEMBERSHIP_NETNS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-membership-netns-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_MEMBERSHIP_NETNS_KEEP") == "1"
	netns := newProductNetNS(t, 4)
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		netns.close()
		if t.Failed() || keep {
			t.Logf("retained partitioned membership artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove partitioned membership artifacts: %v", err)
		}
	})

	reservePort := func() int {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return port
	}
	usedPorts := map[int]bool{}
	reserveDistinct := func() int {
		for {
			port := reservePort()
			if !usedPorts[port] {
				usedPorts[port] = true
				return port
			}
		}
	}
	httpPort := reserveDistinct()
	hashicorpPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct(), reserveDistinct()}
	dataPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	gatewayPort := reserveDistinct()
	addresses := make([]string, 4)
	hashicorpAddresses := make([]string, 4)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
		hashicorpAddresses[i] = netns.address(i, hashicorpPorts[i])
	}
	t.Logf("partitioned membership HTTP=%v HashiCorp=%v", addresses, hashicorpAddresses)
	firewall := newHashiIptablesFirewall(t, netns, hashicorpPorts)
	defer firewall.close(t)

	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	credentials := filepath.Join(root, "credentials")
	specs := make([]string, 0, 4)
	for i := 0; i < 4; i++ {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, addresses[i], 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://10.252.0.254:"+strconv.Itoa(gatewayPort), "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init through product netns address: %s", strings.TrimSpace(string(initResult.stdout)))
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	adminConfig, err := cluster.LoadConfig(filepath.Join(credentials, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := clustergateway.New(clustergateway.Config{Advertise: "http://10.252.0.254:" + strconv.Itoa(gatewayPort), ClusterID: identity.ClusterID, Lease: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	gatewayListener, err := net.Listen("tcp", "10.252.0.254:"+strconv.Itoa(gatewayPort))
	if err != nil {
		_ = gateway.Close()
		t.Fatal(err)
	}
	gatewayHTTP := &http.Server{Handler: gateway}
	go func() { _ = gatewayHTTP.Serve(gatewayListener) }()
	t.Cleanup(func() {
		_ = gatewayHTTP.Close()
		_ = gateway.Close()
	})

	ids := []string{"meta-1", "meta-2", "meta-3", "meta-4"}
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), ids)
	pins := make(map[string]string, 4)
	members := make([]string, 0, 4)
	for i := range ids {
		pins[ids[i]] = tlsFixture.pins[ids[i]]
		members = append(members, ids[i]+"@"+hashicorpAddresses[i])
	}
	bootstrap := make([]hashicorpraft.Member, 3)
	for i := 0; i < 3; i++ {
		bootstrap[i] = hashicorpraft.Member{ID: ids[i], Address: hashicorpAddresses[i]}
	}
	target := make([]hashicorpraft.Member, 0, 4)
	for i := range ids {
		target = append(target, hashicorpraft.Member{ID: ids[i], Address: hashicorpAddresses[i]})
	}
	planDir := filepath.Join(root, "membership-plan")
	if err := os.MkdirAll(planDir, 0o700); err != nil {
		t.Fatal(err)
	}
	planFile := filepath.Join(planDir, "membership-plan.json")
	runMembershipPlanCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 1, "",
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec(target), pins, planFile)

	start := func(index int, join bool) *metaRestartProcess {
		t.Helper()
		name := ids[index]
		state := filepath.Join(root, name)
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", addresses[index], "--advertise", "http://" + addresses[index], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", "http://10.252.0.254:" + strconv.Itoa(gatewayPort), "--consensus-engine", "hashicorp-raft",
			"--hashicorp-bind", hashicorpAddresses[index], "--hashicorp-advertise", hashicorpAddresses[index],
			"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[index],
			"--hashicorp-private-key-file", tlsFixture.keyFiles[index], "--hashicorp-server-name", "127.0.0.1",
			"--hashicorp-members", strings.Join(members[:3], ","),
			"--hashicorp-peer-certificates", strings.Join(hashicorpPins(tlsFixture, ids), ","),
			"--hashicorp-membership-plan", planFile,
		}
		if join {
			args = append(args, "--hashicorp-join-existing")
		}
		process := startProductNetNSProcess(t, root, temp, name, binary, args, netns.namespaces[index])
		processes = append(processes, process)
		return process
	}
	metaProcesses := make([]*metaRestartProcess, 4)
	for i := 0; i < 3; i++ {
		metaProcesses[i] = start(i, false)
	}
	metaProcesses[3] = start(3, true)
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", "10.252.0.254:" + strconv.Itoa(dataPorts[i]), "--advertise", "http://10.252.0.254:" + strconv.Itoa(dataPorts[i]),
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", "http://" + addresses[0],
		})
		processes = append(processes, dataProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://10.252.0.254:"+strconv.Itoa(dataPorts[i]), dataProcesses[i])
	}

	membership := func(index int, method string, request any) metaAuthorityMembershipResult {
		t.Helper()
		endpoint, err := clusterruntime.ControlEndpoint("http://" + addresses[index])
		if err != nil {
			t.Fatal(err)
		}
		rpc, err := cluster.DialRPC(ctx, endpoint, adminConfig.RPCConfig())
		if err != nil {
			t.Fatalf("dial membership control on meta-%d: %v", index+1, err)
		}
		defer rpc.Close()
		var result metaAuthorityMembershipResult
		if err := rpc.Call(ctx, method, request, &result); err != nil {
			t.Fatalf("%s on meta-%d: %v", method, index+1, err)
		}
		return result
	}
	membershipExpectFailure := func(index int, method string, request any, want string) error {
		t.Helper()
		endpoint, err := clusterruntime.ControlEndpoint("http://" + addresses[index])
		if err != nil {
			t.Fatal(err)
		}
		rpc, err := cluster.DialRPC(ctx, endpoint, adminConfig.RPCConfig())
		if err != nil {
			t.Fatalf("dial membership control on meta-%d: %v", index+1, err)
		}
		defer rpc.Close()
		var result metaAuthorityMembershipResult
		err = rpc.Call(ctx, method, request, &result)
		if err == nil {
			t.Fatalf("%s on meta-%d unexpectedly succeeded: %+v", method, index+1, result)
		}
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("%s on meta-%d err=%v, want %q", method, index+1, err, want)
		}
		return err
	}
	waitMembership := func(index int, want int) metaAuthorityMembershipResult {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last metaAuthorityMembershipResult
		var lastErr error
		for time.Now().Before(deadline) {
			endpoint, err := clusterruntime.ControlEndpoint("http://" + addresses[index])
			if err != nil {
				t.Fatal(err)
			}
			rpc, err := cluster.DialRPC(ctx, endpoint, adminConfig.RPCConfig())
			if err == nil {
				var result metaAuthorityMembershipResult
				lastErr = rpc.Call(ctx, "authority.membership.config", struct{}{}, &result)
				_ = rpc.Close()
				if lastErr == nil {
					last = result
					if len(result.Members) == want {
						return result
					}
				}
			} else {
				lastErr = err
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("committed membership on meta-%d stayed %+v err=%v, want %d voters", index+1, last.Members, lastErr, want)
		return metaAuthorityMembershipResult{}
	}

	leader := waitMetaRuntimeLeader(t, ctx, addresses[:3], metaProcesses[:3], clientHTTP)
	if leader.index == 3 {
		t.Fatalf("join-only meta-4 became leader before AddVoter: %+v", leader.status)
	}
	client := dialMetaFilesClient(t, ctx, addresses, clientHTTP, identity)
	baseline := metaRestartPayload("partitioned membership baseline", 4096)
	writeMetaRestartFile(t, ctx, client, "partitioned-membership-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "partitioned-membership-baseline.bin", baseline)
	_ = client.Close()

	if got := waitMembership(leader.index, 3); len(got.Members) != 3 {
		t.Fatalf("initial membership = %+v, want three bootstrap voters", got)
	}

	// Isolate one bootstrap follower at the Raft-port level. The HTTP endpoint
	// stays reachable, so this is a transport partition rather than an outage.
	isolated := -1
	for i := 0; i < 3; i++ {
		if i != leader.index {
			isolated = i
			break
		}
	}
	if isolated < 0 {
		t.Fatal("no follower available for the Raft-port partition")
	}
	isolatedBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[isolated], clientHTTP)
	if err != nil {
		t.Fatalf("read partitioned follower status before DROP: %v", err)
	}
	firewall.block(isolated)
	if _, err := readMetaRuntimeStatus(ctx, "http://"+addresses[isolated], clientHTTP); err != nil {
		t.Fatalf("partitioned follower HTTP became unavailable: %v", err)
	}
	firewall.requireTraffic(t, isolated)

	addRequest := metaAuthorityMembershipRequest{ID: ids[3], Address: hashicorpAddresses[3]}
	added := membership(leader.index, "authority.membership.add", addRequest)
	if len(added.Members) != 4 {
		t.Fatalf("membership after partitioned AddVoter = %+v, want four voters", added.Members)
	}
	// The control RPC is leader-gated by design: a follower cut off from the
	// quorum must not answer membership state even from its local replica.
	membershipExpectFailure(isolated, "authority.membership.config", struct{}{}, "not active quorum leader")
	isolatedAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[isolated], clientHTTP)
	if err != nil {
		t.Fatalf("read partitioned follower status after AddVoter: %v", err)
	}
	if isolatedAfter.Last != isolatedBefore.Last || isolatedAfter.Committed != isolatedBefore.Committed || isolatedAfter.Applied != isolatedBefore.Applied || isolatedAfter.HeadHash != isolatedBefore.HeadHash {
		t.Fatalf("partitioned follower advanced during AddVoter: before=%+v after=%+v", isolatedBefore, isolatedAfter)
	}
	client = dialMetaFilesClient(t, ctx, addresses, clientHTTP, identity)
	majority := metaRestartPayload("partitioned membership majority", 4096)
	writeMetaRestartFile(t, ctx, client, "partitioned-membership-majority.bin", majority)
	readMetaRestartFile(t, ctx, client, "partitioned-membership-majority.bin", majority)
	_ = client.Close()

	firewall.allow(isolated)
	if after := waitMembership(leader.index, 4); len(after.Members) != 4 {
		t.Fatalf("leader membership after restore = %+v, want four voters", after.Members)
	}
	// The configuration change is a Raft log entry, so the restored follower's
	// applied cut catching up to the leader proves it received the new voter set
	// without any process restart or in-process relay.
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[isolated], metaProcesses[isolated], leader.status, clientHTTP)
	t.Logf("partitioned follower caught up to the four-voter configuration after restore")

	// Refresh leadership after AddVoter and follower catch-up; elections can move
	// the leader during the partition and plan installs.
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)

	// Revision 2 omits one non-leader bootstrap voter. Install it on every live
	// voter (their HTTP endpoints remain reachable), then partition that member
	// before RemoveServer so the committed removal is only visible to survivors.
	removed := 1
	if leader.index == 1 {
		removed = 2
	}
	if removed == isolated {
		if removed == 1 {
			removed = 2
		} else {
			removed = 1
		}
	}
	plan2Members := make([]hashicorpraft.Member, 0, 3)
	for i := range target {
		if i != removed {
			plan2Members = append(plan2Members, target[i])
		}
	}
	plan2Pins := make(map[string]string, 3)
	for i := range ids {
		if i != removed {
			plan2Pins[ids[i]] = pins[ids[i]]
		}
	}
	plan2File := filepath.Join(planDir, "membership-plan-r2.json")
	runMembershipPlanCLI(t, ctx, root, temp, binary, filepath.Join(credentials, "meta-1.json"), 2, planFile,
		hashicorpVoterSpec(bootstrap), hashicorpVoterSpec(plan2Members), plan2Pins, plan2File)
	rawPlan2, err := os.ReadFile(plan2File)
	if err != nil {
		t.Fatalf("read plan revision 2: %v", err)
	}
	var plan2 hashicorpraft.MembershipPlan
	if err := json.Unmarshal(rawPlan2, &plan2); err != nil {
		t.Fatalf("decode plan revision 2: %v", err)
	}
	for i := 0; i < 4; i++ {
		if i == removed {
			continue
		}
		installed := membership(i, "authority.membership.plan", metaAuthorityMembershipPlanRequest{Plan: plan2})
		if installed.PlanRevision != 2 || installed.PlanDigest != plan2.Digest || installed.PlanMemberCount != 3 {
			t.Fatalf("meta-%d online plan install = %+v, want revision 2 digest %s with three members", i+1, installed, plan2.Digest)
		}
	}

	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	if leader.index == removed {
		t.Fatalf("removal target meta-%d became leader before RemoveServer; refusing to partition the leader", removed+1)
	}
	removedBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[removed], clientHTTP)
	if err != nil {
		t.Fatalf("read member status before its removal DROP: %v", err)
	}
	firewall.block(removed)
	removeRequest := metaAuthorityMembershipRequest{ID: ids[removed]}
	removedResult := membership(leader.index, "authority.membership.remove", removeRequest)
	if len(removedResult.Members) != 3 {
		t.Fatalf("membership after partitioned RemoveServer = %+v, want three voters", removedResult.Members)
	}
	for _, member := range removedResult.Members {
		if member.ID == ids[removed] {
			t.Fatalf("partitioned removed member %s remains committed: %+v", ids[removed], removedResult.Members)
		}
	}
	membershipExpectFailure(removed, "authority.membership.config", struct{}{}, "not active quorum leader")
	removedAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[removed], clientHTTP)
	if err != nil {
		t.Fatalf("read partitioned member status after its removal: %v", err)
	}
	if removedAfter.LeaderID == ids[removed] || removedAfter.Applied > removedBefore.Applied {
		t.Fatalf("partitioned removed member advanced past its local cut or claimed leadership: before=%+v after=%+v", removedBefore, removedAfter)
	}
	reAdd := metaAuthorityMembershipRequest{ID: ids[removed], Address: hashicorpAddresses[removed]}
	membershipExpectFailure(leader.index, "authority.membership.add", reAdd, "not in the plan")

	client = dialMetaFilesClient(t, ctx, addresses, clientHTTP, identity)
	afterRemove := metaRestartPayload("partitioned membership after remove", 4096)
	writeMetaRestartFile(t, ctx, client, "partitioned-membership-after-remove.bin", afterRemove)
	readMetaRestartFile(t, ctx, client, "partitioned-membership-after-remove.bin", afterRemove)
	_ = client.Close()

	firewall.allow(removed)
	// A running server that has been removed from the configuration may keep its
	// stale higher term and disturb the survivors after the partition heals.
	// The operator therefore decommissions it (stops the process) before the
	// survivors are required to converge; it is never re-admitted implicitly.
	time.Sleep(200 * time.Millisecond)
	if removedStatus, err := readMetaRuntimeStatus(ctx, "http://"+addresses[removed], clientHTTP); err == nil && removedStatus.LeaderID == ids[removed] {
		t.Fatalf("removed partitioned member became leader after restore: %+v", removedStatus)
	}
	metaProcesses[removed].terminate(t)
	metaProcesses[removed] = nil
	survivors := make([]string, 0, 3)
	survivorProcesses := make([]*metaRestartProcess, 0, 3)
	survivorOriginal := make([]int, 0, 3)
	for i := 0; i < 4; i++ {
		if i != removed {
			survivors = append(survivors, addresses[i])
			survivorProcesses = append(survivorProcesses, metaProcesses[i])
			survivorOriginal = append(survivorOriginal, i)
		}
	}
	leader = waitMetaRuntimeLeader(t, ctx, survivors, survivorProcesses, clientHTTP)
	activeDeadline := time.Now().Add(20 * time.Second)
	var leaderOriginal int
	for {
		leaderOriginal = survivorOriginal[leader.index]
		status, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leaderOriginal], clientHTTP)
		if err == nil && status.Active && status.Ready {
			leader.status = status
			break
		}
		if time.Now().After(activeDeadline) {
			t.Fatalf("survivor leader meta-%d did not become active after the removed process stopped: status=%+v err=%v", leaderOriginal+1, status, err)
		}
		time.Sleep(100 * time.Millisecond)
		leader = waitMetaRuntimeLeader(t, ctx, survivors, survivorProcesses, clientHTTP)
	}
	if final := waitMembership(leaderOriginal, 3); len(final.Members) != 3 {
		t.Fatalf("survivors membership after restore = %+v, want three voters", final.Members)
	}
	membershipExpectFailure(leaderOriginal, "authority.membership.add", reAdd, "not in the plan")
	client = dialMetaFilesClient(t, ctx, survivors, clientHTTP, identity)
	final := metaRestartPayload("partitioned membership final", 4096)
	writeMetaRestartFile(t, ctx, client, "partitioned-membership-final.bin", final)
	readMetaRestartFile(t, ctx, client, "partitioned-membership-final.bin", final)
	_ = client.Close()
	t.Logf("partitioned membership converged: leader=meta-%d isolated=meta-%d removed=meta-%d survivors=%v; same-host netns/iptables only", leaderOriginal+1, isolated+1, removed+1, survivors)
}
