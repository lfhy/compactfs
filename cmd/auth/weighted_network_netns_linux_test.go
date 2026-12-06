//go:build linux

package auth

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

// TestAuthWeightedNetworkIsolationNetNS runs three real weighted AuthServer
// subprocesses in owned Linux network namespaces. It exercises a live
// follower loss, no-majority rejection, replacement election and restart
// catch-up through real veth isolation. This is an opt-in same-host gate; it
// does not qualify cross-host networking or power-loss recovery.
func TestAuthWeightedNetworkIsolationNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_AUTH_WEIGHTED_NETNS") != "1" {
		t.Skip("set COMPACTFS_AUTH_WEIGHTED_NETNS=1 for the weighted Auth product netns gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("weighted Auth product netns gate requires root")
	}
	ipPath, err := exec.LookPath("ip")
	if err != nil {
		t.Skipf("weighted Auth product netns gate requires iproute2: %v", err)
	}
	workRoot := os.Getenv("CPFS_AUTH_WEIGHTED_NETNS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-auth-weighted-netns-")
	if err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_AUTH_WEIGHTED_NETNS_KEEP") == "1"
	netns := newAuthHashiCorpNetNS(t, ipPath, workRoot)
	var processes []*authHashiCorpNetNSProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].stop(t)
			}
		}
		netns.close()
		if t.Failed() || keep {
			t.Logf("retained weighted Auth product netns artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove weighted Auth product netns artifacts: %v", err)
		}
	})

	httpPort := authHashiCorpNetNSFreePort(t)
	addresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
	}
	roles := filepath.Join(root, "roles")
	weightedMembers := make([]string, len(addresses))
	for i, address := range addresses {
		weightedMembers[i] = fmt.Sprintf("auth-%d@http://%s@1@%d", i+1, address, 100-i*10)
	}
	initialize := servercli.New(conf.GatewayOptions{})
	if err := initialize.Init("init", "--directory", roles, "--data-nodes", "3", "--meta-server", "http://"+netns.gatewayAddress()+":1", "--auth-raft-members", strings.Join(weightedMembers, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}

	specs := make([]authHashiCorpNetNSSpec, len(addresses))
	for i := range addresses {
		configPath := filepath.Join(roles, fmt.Sprintf("auth-%d.json", i+1))
		cfg, err := cluster.LoadConfig(configPath)
		if err != nil {
			t.Fatal(err)
		}
		clusterruntime.ResolveBootstrap(&cfg, configPath)
		if cfg.Consensus == nil || cfg.Consensus.Engine != "" && cfg.Consensus.Engine != "weighted-raft" {
			t.Fatalf("Auth %d did not retain weighted engine: %+v", i, cfg.Consensus)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("weighted Auth config %d: %v", i, err)
		}
		specs[i] = authHashiCorpNetNSSpec{
			Config: cfg, StatePath: filepath.Join(root, fmt.Sprintf("state-%d.db", i+1)),
			Host: netns.ipAddress(i), Port: httpPort, Advertise: "http://" + addresses[i], NetworkNamespace: netns.namespaces[i],
		}
	}
	admin, err := cluster.LoadConfig(filepath.Join(roles, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	start := func(index int) *authHashiCorpNetNSProcess {
		t.Helper()
		process := startAuthHashiCorpNetNSProcess(t, root, specs[index])
		processes = append(processes, process)
		return process
	}
	active := make([]*authHashiCorpNetNSProcess, len(specs))
	for i := range specs {
		active[i] = start(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	leader := waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	client := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := client.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "weighted-netns-initial"}); err != nil {
		t.Fatalf("initial weighted Auth commit: %v", err)
	}

	follower := (leader + 1) % len(active)
	netns.setBlocked(follower, true)
	if active[follower].exited() {
		t.Fatalf("isolated weighted Auth follower exited: %v", active[follower].exitError())
	}
	waitAuthHashiCorpNetNSUnreachable(t, ctx, "http://"+addresses[follower])
	if active[follower].exited() {
		t.Fatalf("isolated weighted Auth follower exited instead of remaining alive behind a down veth: %v", active[follower].exitError())
	}
	majorityClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := majorityClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "weighted-netns-majority"}); err != nil {
		t.Fatalf("weighted Auth majority commit: %v", err)
	}
	netns.setBlocked(follower, false)
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	replicatedCatalog, err := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey).Catalog(ctx)
	if err != nil || !authHashiCorpNetNSHasPolicy(replicatedCatalog, "weighted-netns-majority") {
		t.Fatalf("weighted Auth follower recovery catalog=%+v err=%v", replicatedCatalog, err)
	}

	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	for i := range active {
		if i != leader {
			netns.setBlocked(i, true)
		}
	}
	if active[leader].exited() {
		t.Fatalf("weighted Auth leader exited after both follower veths were isolated: %v", active[leader].exitError())
	}
	minorityBefore, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read weighted Auth minority status before rejected mutation: %v", err)
	}
	waitAuthHashiCorpNetNSNotReady(t, ctx, "http://"+addresses[leader])
	minorityClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := minorityClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "weighted-netns-no-majority"}); err == nil {
		t.Fatal("weighted Auth minority acknowledged namespace mutation")
	}
	for i := range active {
		netns.setBlocked(i, false)
	}
	minorityAfter, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read weighted Auth minority status after rejected mutation: %v", err)
	}
	assertAuthHashiCorpNetNSStatusUnchanged(t, minorityBefore, minorityAfter, "weighted no-majority rejection")

	oldLeader := leader
	// Keep the former leader alive while its veth is isolated. The surviving
	// majority must elect and commit without allowing a live stale process to
	// acknowledge a mutation after its quorum connection is restored.
	netns.setBlocked(oldLeader, true)
	if active[oldLeader].exited() {
		t.Fatalf("isolated weighted Auth leader exited: %v", active[oldLeader].exitError())
	}
	leader = waitAuthHashiCorpNetNSLeaderExcept(t, ctx, addresses, active, oldLeader)
	replacementClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := replacementClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "weighted-netns-replacement"}); err != nil {
		t.Fatalf("weighted Auth replacement commit: %v", err)
	}
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	expectedStatus, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read weighted Auth replacement status: %v", err)
	}
	// Reconnect the still-live old process before catch-up. Its first
	// authenticated mutation must fail, and its durable sequence cannot pass
	// the replacement cut. This exercises the weighted Auth HTTP/Raft path.
	netns.setBlocked(oldLeader, false)
	if active[oldLeader].exited() {
		t.Fatalf("weighted Auth leader exited before stale probe: %v", active[oldLeader].exitError())
	}
	staleBefore, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[oldLeader])
	if err != nil {
		t.Fatalf("read weighted Auth stale status before rejected mutation: %v", err)
	}
	if staleBefore.Last > expectedStatus.Last || staleBefore.Committed > expectedStatus.Committed || staleBefore.Applied > expectedStatus.Applied {
		t.Fatalf("weighted stale Auth leader advanced beyond replacement cut before probe: stale=%+v replacement=%+v", staleBefore, expectedStatus)
	}
	staleCtx, stopStale := context.WithTimeout(ctx, 5*time.Second)
	staleClient := authRaftTestClient(t, "http://"+addresses[oldLeader], specs[oldLeader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	_, staleWriteErr := staleClient.CreateNamespace(staleCtx, clusterauth.NamespacePolicy{Name: "weighted-netns-live-stale"})
	stopStale()
	if staleWriteErr == nil {
		t.Fatal("reconnected stale weighted Auth leader acknowledged a namespace mutation")
	}
	staleAfter, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[oldLeader])
	if err != nil {
		t.Fatalf("read weighted Auth stale status after rejected mutation: %v", err)
	}
	if staleAfter.Last > expectedStatus.Last || staleAfter.Committed > expectedStatus.Committed || staleAfter.Applied > expectedStatus.Applied {
		t.Fatalf("weighted stale Auth leader advanced beyond replacement cut: stale=%+v replacement=%+v err=%v", staleAfter, expectedStatus, staleWriteErr)
	}
	t.Logf("live stale weighted Auth write rejected: before=%+v after=%+v replacement=%+v err=%v", staleBefore, staleAfter, expectedStatus, staleWriteErr)
	waitAuthHashiCorpNetNSStatus(t, ctx, "http://"+addresses[oldLeader], expectedStatus)

	// Retain the existing process-level restart/readback check after the live
	// stale probe and catch-up have completed.
	active[oldLeader].kill(t)
	active[oldLeader] = start(oldLeader)
	waitAuthHashiCorpNetNSStatus(t, ctx, "http://"+addresses[oldLeader], expectedStatus)
	recoveredCatalog, err := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey).Catalog(ctx)
	if err != nil || !authHashiCorpNetNSHasPolicy(recoveredCatalog, "weighted-netns-replacement") || !authHashiCorpNetNSHasPolicy(recoveredCatalog, "weighted-netns-majority") {
		t.Fatalf("weighted Auth replacement catalog=%+v err=%v", recoveredCatalog, err)
	}
}
