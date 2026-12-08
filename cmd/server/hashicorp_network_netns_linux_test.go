//go:build linux

package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// TestMetaHashiCorpNetworkIsolationNetNS runs the product Meta command in
// three owned Linux network namespaces. The test is opt-in because it needs
// root and iproute2. It brings down one namespace veth for a live follower,
// then both follower veths, and finally the old leader veth; all failures are
// real namespace-level TCP isolation, not an in-process relay.
func TestMetaHashiCorpNetworkIsolationNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_NETNS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_NETNS=1 for the product netns gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("product netns gate requires root")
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

	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_HASHICORP_PROCESS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-netns-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_NETNS_KEEP") == "1"
	netns := newProductNetNS(t, 3)
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		netns.close()
		if t.Failed() || keep {
			t.Logf("retained product netns artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove product netns artifacts: %v", err)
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
	httpPort, hashicorpPort := reserveDistinct(), reserveDistinct()
	dataPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	gatewayPort := reserveDistinct()
	addresses := make([]string, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
		hashicorpAddresses[i] = netns.address(i, hashicorpPort)
	}
	t.Logf("product netns HTTP=%v HashiCorp=%v", addresses, hashicorpAddresses)

	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	credentials := filepath.Join(root, "credentials")
	specs := make([]string, 0, len(addresses))
	for i, address := range addresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://10.252.0.254:"+strconv.Itoa(gatewayPort), "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init through product netns address: %s", strings.TrimSpace(string(initResult.stdout)))
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	admin, err := cluster.LoadConfig(filepath.Join(credentials, "admin.json"))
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

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1", "meta-2", "meta-3"})
	members := make([]string, 0, len(addresses))
	pins := make([]string, 0, len(addresses))
	for i, address := range hashicorpAddresses {
		members = append(members, fmt.Sprintf("meta-%d@%s", i+1, address))
		pins = append(pins, fmt.Sprintf("meta-%d=%s", i+1, tlsFixture.pins[fmt.Sprintf("meta-%d", i+1)]))
	}
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		process := startProductNetNSProcess(t, root, temp, name, binary, args, netns.namespaces[len(processes)%3])
		processes = append(processes, process)
		return process
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	metaConfigs := make([]cluster.Config, 3)
	metaArgs := make([][]string, 3)
	authorityDirectories := make(map[string]string, len(metaConfigs))
	for i := range addresses {
		state := filepath.Join(root, fmt.Sprintf("meta-%d", i+1))
		metaConfigs[i], err = cluster.LoadConfig(filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		authorityDirectories[metaConfigs[i].ReplicaID] = filepath.Join(state, "authority")
	}
	prepareMetaHashiCorpNetNSAuthorityRoots(t, root, metaConfigs, hashicorpAddresses, tlsFixture.pins, authorityDirectories)
	for i := range addresses {
		state := filepath.Join(root, fmt.Sprintf("meta-%d", i+1))
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)),
			"--listen", addresses[i], "--advertise", "http://" + addresses[i], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", "http://10.252.0.254:" + strconv.Itoa(gatewayPort), "--consensus-engine", "hashicorp-raft",
			"--hashicorp-bind", hashicorpAddresses[i], "--hashicorp-advertise", hashicorpAddresses[i],
			"--hashicorp-ca-file", tlsFixture.caFile, "--hashicorp-certificate-file", tlsFixture.certFiles[i],
			"--hashicorp-private-key-file", tlsFixture.keyFiles[i], "--hashicorp-server-name", "127.0.0.1",
			"--hashicorp-members", strings.Join(members, ","), "--hashicorp-peer-certificates", strings.Join(pins, ","),
		}
		metaArgs[i] = args
		metaProcesses[i] = start(fmt.Sprintf("meta-%d", i+1), args...)
	}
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
	leader := waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)

	// The first veth fault leaves a live follower stale while its two peers can
	// still commit. The HTTP endpoint also disappears from the host, proving the
	// namespace was isolated rather than merely rejecting an application RPC.
	follower := (leader.index + 1) % 3
	netns.setBlocked(follower, true)
	if metaProcesses[follower].hasExited() {
		t.Fatalf("isolated follower exited: %v", metaProcesses[follower].exitError())
	}
	client := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	waitMetaRestartUnreachable(t, ctx, "http://"+addresses[follower], client)
	leaderBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatal(err)
	}
	majorityCtx, stopMajority := context.WithTimeout(ctx, 15*time.Second)
	majorityClient, err := clusterfs.Dial(majorityCtx, clusterfs.ClientConfig{Server: "http://" + addresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	if err != nil {
		stopMajority()
		t.Fatalf("dial leader while follower isolated: %v", err)
	}
	writeMetaRestartFile(t, majorityCtx, majorityClient, "netns-majority.bin", metaRestartPayload("netns-majority", 4096))
	_ = majorityClient.Close()
	stopMajority()
	waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	leaderAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil || leaderAfter.Last <= leaderBefore.Last {
		t.Fatalf("majority did not commit while follower isolated: before=%+v after=%+v err=%v", leaderBefore, leaderAfter, err)
	}
	netns.setBlocked(follower, false)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[follower], metaProcesses[follower], leaderAfter, clientHTTP)

	// Block both followers. A lone leader must lose Active and reject a
	// mutation. After restoration, pause a writer after RF3 publication but
	// before its namespace mapping commit, then isolate its leader.
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	for i := range metaProcesses {
		if i != leader.index {
			netns.setBlocked(i, true)
		}
	}
	for i := range metaProcesses {
		if i != leader.index && metaProcesses[i].hasExited() {
			t.Fatalf("isolated HashiCorp follower %d exited before minority check: %v", i, metaProcesses[i].exitError())
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	lostLeader := false
	for time.Now().Before(deadline) {
		status, statusErr := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
		if statusErr == nil && !status.Active {
			lostLeader = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !lostLeader {
		t.Fatal("isolated Meta leader remained active without a majority")
	}
	minorityCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	minority, dialErr := clusterfs.Dial(minorityCtx, clusterfs.ClientConfig{Server: "http://" + addresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	var minorityErr error = dialErr
	if dialErr == nil {
		_, minorityErr = minority.CreateData(minorityCtx, 1, "netns-no-majority.bin", 0)
		_ = minority.Close()
	}
	stop()
	if minorityErr == nil {
		t.Fatal("netns minority acknowledged mutation")
	}
	for i := range metaProcesses {
		netns.setBlocked(i, false)
	}
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[leader.index], metaProcesses[leader.index])
	crashed := prepareHashiCorpPausedCrash(t, root, "http://"+addresses[leader.index], credentials, clientHTTP, "crash-before-kill-target.bin", "crash-serving-kill")
	orphan := crashed.crashOrphanDescriptor(t)
	oldLeader := leader.index
	// Keep the old service alive while its veth is isolated. Its process must
	// not be able to turn the lost quorum into a committed lease release.
	netns.setBlocked(oldLeader, true)
	if metaProcesses[oldLeader].hasExited() {
		t.Fatalf("crashed writer leader exited while isolated: %v", metaProcesses[oldLeader].exitError())
	}
	fenceCtx, stopFence := context.WithDeadline(ctx, crashed.record.Expires)
	defer stopFence()
	newLeader := waitMetaRuntimeLeaderExcept(t, fenceCtx, addresses, metaProcesses, clientHTTP, oldLeader)
	if newLeader.index == oldLeader {
		t.Fatal("isolated old leader remained selected")
	}
	// Authority.Active precedes activation FenceAll and Files publication.
	// The product health endpoint requires the actual Files service, a current
	// quorum check and healthy Data; only then take one fresh durable List.
	waitMetaRestartProcessHealth(t, fenceCtx, "http://"+addresses[newLeader.index], metaProcesses[newLeader.index])
	crashed.assertOldSessionFenced(t, fenceCtx, "http://"+addresses[newLeader.index])
	crashed.assertReplacement(t, fenceCtx, "http://"+addresses[newLeader.index])
	// The crashed writer published an RF3 object and descriptor without a
	// namespace mapping. Online GC is still fail-closed in the product: a Meta
	// started with --maintenance-gc exits because the replicated deletion fence
	// does not exist yet, so this timeline asserts the honest boundary instead of
	// deleting orphan bytes out of band. The orphan must survive intact on every
	// Data member, stay unreachable through the replacement, and never replace
	// the committed replacement mapping.
	var dataRoots []string
	for i := range dataProcesses {
		dataRoots = append(dataRoots, filepath.Join(root, fmt.Sprintf("data-%d", i+1)))
	}
	assertHashiCorpOrphanRetained(t, dataRoots, orphan)
	clientAfterLeader := crashed.filesClient(t, fenceCtx, "http://"+addresses[newLeader.index])
	readMetaRestartFile(t, fenceCtx, clientAfterLeader, crashed.name, metaRestartPayload("netns-replacement-committed", len(crashed.baseline)))
	if err := clientAfterLeader.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("crash orphan retained after leader change (online GC blocked by replicated-deletion-fence gate): old_fence=%d replacement_node=%s object=%s bytes=%d",
		crashed.record.Fence, addresses[newLeader.index], orphan.ObjectID, len(crashed.paused))
	newLeader.status, err = readMetaRuntimeStatus(ctx, "http://"+addresses[newLeader.index], clientHTTP)
	if err != nil {
		t.Fatal(err)
	}
	// Reconnect the still-live old process before it has caught up. A direct
	// client request to that endpoint must fail closed in the stale term and
	// must not advance beyond the replacement's committed cut. This exercises
	// the product service and HTTP/Raft transport, rather than only Authority.
	netns.setBlocked(oldLeader, false)
	if metaProcesses[oldLeader].hasExited() {
		t.Fatalf("old leader exited before stale live-writer probe: %v", metaProcesses[oldLeader].exitError())
	}
	staleBefore, staleBeforeErr := readMetaRuntimeStatus(ctx, "http://"+addresses[oldLeader], clientHTTP)
	if staleBeforeErr != nil {
		t.Fatalf("read stale Meta leader status before rejected mutation: %v", staleBeforeErr)
	}
	if staleBefore.Last > newLeader.status.Last || staleBefore.Committed > newLeader.status.Committed || staleBefore.Applied > newLeader.status.Applied {
		t.Fatalf("stale Meta leader advanced beyond replacement cut before probe: stale=%+v replacement=%+v", staleBefore, newLeader.status)
	}
	staleCtx, stopStale := context.WithTimeout(fenceCtx, 5*time.Second)
	staleClient, staleDialErr := clusterfs.Dial(staleCtx, clusterfs.ClientConfig{
		Server: "http://" + addresses[oldLeader], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
	})
	var staleWriteErr error = staleDialErr
	if staleDialErr == nil {
		_, staleWriteErr = staleClient.CreateData(staleCtx, 1, "netns-live-stale.bin", 0)
		_ = staleClient.Close()
	}
	stopStale()
	if staleWriteErr == nil {
		t.Fatal("reconnected stale Meta leader acknowledged a mutation")
	}
	staleStatus, staleStatusErr := readMetaRuntimeStatus(ctx, "http://"+addresses[oldLeader], clientHTTP)
	if staleStatusErr != nil {
		t.Fatalf("read stale Meta leader status after rejected mutation: %v", staleStatusErr)
	}
	if staleStatus.Last > newLeader.status.Last || staleStatus.Committed > newLeader.status.Committed || staleStatus.Applied > newLeader.status.Applied {
		t.Fatalf("stale Meta leader advanced beyond replacement cut: stale=%+v replacement=%+v err=%v", staleStatus, newLeader.status, staleWriteErr)
	}
	t.Logf("live stale Meta write rejected: before=%+v after=%+v replacement=%+v err=%v", staleBefore, staleStatus, newLeader.status, staleWriteErr)
	waitMetaRuntimeProcessApplied(t, fenceCtx, "http://"+addresses[oldLeader], metaProcesses[oldLeader], newLeader.status, clientHTTP)

	// Kill and reopen the original durable state only after the live stale
	// probe and catch-up readback. The restart check retains the existing
	// process-level recovery evidence without replacing the stale probe.
	metaProcesses[oldLeader].killNine(t)
	metaProcesses[oldLeader] = nil
	restarted := startProductNetNSProcess(t, root, temp, "meta-restarted", binary, metaArgs[oldLeader], netns.namespaces[oldLeader])
	processes = append(processes, restarted)
	metaProcesses[oldLeader] = restarted
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[oldLeader], restarted, newLeader.status, clientHTTP)

	// Keep a second writer's original local plan alive while an authenticated
	// administrator advances its durable generation on the same Files service.
	// This independently reaches native admission rather than missing-plan
	// rejection after the failover above.
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[leader.index], metaProcesses[leader.index])
	assertHashiCorpNativeWriterAdmission(t, ctx, "http://"+addresses[leader.index], credentials, root, clientHTTP)

	// Exercise the authenticated target-stop route over the same real
	// namespace/veth transport after the quorum, stale-writer and restart
	// checks. Accepted must make the selected product Run return through the
	// bounded lifecycle bridge; it is not a completion or inventory proof.
	targetIndex := leader.index
	targetManifest, intent, err := metaHashiCorpNetNSTargetStopFixture(metaConfigs, authorityDirectories, targetIndex)
	if err != nil {
		t.Fatalf("build Meta target-stop fixture: %v", err)
	}
	intentDirectory := authorityDirectories[metaConfigs[targetIndex].ReplicaID]
	if err := cm.PublishHashiCorpTargetStopIntent(intentDirectory, intent); err != nil {
		t.Fatalf("publish Meta target-stop intent: %v", err)
	}
	intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatalf("hash Meta target-stop intent: %v", err)
	}
	callerID := metaConfigs[targetIndex].Identities[admin.AccessKeyID].Principal
	request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(intentDirectory), intentSHA, metaConfigs[targetIndex].ReplicaID, callerID)
	if err != nil {
		t.Fatalf("build Meta target-stop request: %v", err)
	}
	rpc := clusterruntime.HashiCorpTargetStopRPC{Endpoint: "http://" + addresses[targetIndex] + "/v1/control", RPC: cluster.RPCClientConfig{
		ClusterID: metaConfigs[targetIndex].ClusterID, NodeID: metaConfigs[targetIndex].NodeID,
		AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20,
	}}
	accepted, err := rpc.Request(ctx, request)
	if err != nil {
		t.Fatalf("authenticated Meta target-stop RPC: %v", err)
	}
	if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		t.Fatalf("validate Meta target-stop acceptance: %v", err)
	}
	select {
	case <-metaProcesses[targetIndex].done:
	case <-time.After(30 * time.Second):
		t.Fatalf("Meta target %s did not return after accepted target-stop", metaConfigs[targetIndex].ReplicaID)
	}
	if err := metaProcesses[targetIndex].exitError(); err != nil {
		t.Logf("Meta target %s returned after accepted target-stop: %v", metaConfigs[targetIndex].ReplicaID, err)
	}
	if err := runMetaHashiCorpNetNSBatchInventory(t, root, targetManifest, authorityDirectories, metaConfigs, metaProcesses, addresses, admin, ctx, request); err != nil {
		t.Fatalf("Meta target stop batch inventory: %v", err)
	}
}

func prepareMetaHashiCorpNetNSAuthorityRoots(t *testing.T, root string, configs []cluster.Config, addresses []string, pins map[string]string, destinations map[string]string) {
	t.Helper()
	if len(configs) == 0 || len(configs) != len(addresses) || len(destinations) != len(configs) {
		t.Fatal("Meta HashiCorp migration fixture member map is incomplete")
	}
	first := configs[0]
	if first.Consensus == nil || first.Consensus.GroupID == "" || first.Consensus.Generation == 0 {
		t.Fatal("Meta HashiCorp migration fixture requires weighted consensus identity")
	}
	now := time.Date(2026, 12, 6, 13, 0, 0, 0, time.UTC)
	sourceDirectory := filepath.Join(root, "authority-source")
	source, err := cm.Open(cm.Config{
		Directory: sourceDirectory, ClusterID: first.ClusterID, NodeID: first.ReplicaID,
		PeerNodeID: "raft:weighted-source", Incarnation: first.Incarnation, Epoch: first.AuthEpoch,
		Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true,
	})
	if err != nil {
		t.Fatalf("open Meta weighted migration source: %v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("close Meta weighted migration source: %v", err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(sourceDirectory, cm.EngineHashiCorpRaft, now)
	if err != nil {
		t.Fatalf("plan Meta HashiCorp migration source: %v", err)
	}
	members := make([]cm.HashiCorpTargetMember, 0, len(configs))
	for i, cfg := range configs {
		if cfg.Consensus == nil {
			t.Fatalf("Meta HashiCorp config %s has no consensus", cfg.ReplicaID)
		}
		members = append(members, cm.HashiCorpTargetMember{NodeID: cfg.ReplicaID, Address: addresses[i], PeerNodeID: "raft:" + cfg.ReplicaID, Incarnation: cfg.Incarnation, Epoch: cfg.AuthEpoch, CertificateFingerprint: pins[cfg.ReplicaID]})
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, first.ClusterID, first.Consensus.GroupID, first.Consensus.Generation, first.AuthEpoch, members, now)
	if err != nil {
		t.Fatalf("build Meta HashiCorp target manifest: %v", err)
	}
	if err := cm.PrepareHashiCorpAuthorityRootSet(sourceDirectory, target, destinations, filepath.Join(root, "authority-quarantine")); err != nil {
		t.Fatalf("prepare Meta HashiCorp Authority roots: %v", err)
	}
}

func metaHashiCorpNetNSTargetStopFixture(configs []cluster.Config, authorityDirectories map[string]string, targetIndex int) (cm.HashiCorpTargetManifest, cm.HashiCorpTargetStopIntent, error) {
	if targetIndex < 0 || targetIndex >= len(configs) {
		return cm.HashiCorpTargetManifest{}, cm.HashiCorpTargetStopIntent{}, fmt.Errorf("Meta target index %d is out of range", targetIndex)
	}
	directory := authorityDirectories[configs[targetIndex].ReplicaID]
	if strings.TrimSpace(directory) == "" {
		return cm.HashiCorpTargetManifest{}, cm.HashiCorpTargetStopIntent{}, fmt.Errorf("missing Meta Authority directory for %s", configs[targetIndex].ReplicaID)
	}
	target, err := cm.LoadHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(directory))
	if err != nil {
		return cm.HashiCorpTargetManifest{}, cm.HashiCorpTargetStopIntent{}, fmt.Errorf("load staged Meta target manifest: %w", err)
	}
	intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("a", 64), configs[targetIndex].ReplicaID, time.Date(2026, 12, 6, 12, 1, 0, 0, time.UTC))
	return target, intent, err
}

func runMetaHashiCorpNetNSBatchInventory(t *testing.T, root string, target cm.HashiCorpTargetManifest, authorityDirectories map[string]string, configs []cluster.Config, processes []*metaRestartProcess, addresses []string, admin cluster.Config, ctx context.Context, existingRequest cm.HashiCorpTargetStopRequest) error {
	t.Helper()
	byID := make(map[string]int, len(configs))
	for i, cfg := range configs {
		byID[cfg.ReplicaID] = i
	}
	supervisors := make(map[string]clusterruntime.HashiCorpTargetStopSupervisor, len(target.Members))
	stateDirectories := make(map[string]string, len(target.Members))
	completionRoot := filepath.Join(root, "target-stop-batch-completions")
	for _, member := range target.Members {
		index, ok := byID[member.NodeID]
		if !ok {
			return fmt.Errorf("target member %s has no Meta process", member.NodeID)
		}
		directory := authorityDirectories[member.NodeID]
		if strings.TrimSpace(directory) == "" {
			return fmt.Errorf("target member %s has no Authority directory", member.NodeID)
		}
		request := existingRequest
		if member.NodeID != existingRequest.MemberID {
			intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("a", 64), member.NodeID, time.Date(2026, 12, 6, 12, 6, 0, 0, time.UTC))
			if err != nil {
				return err
			}
			if err := cm.PublishHashiCorpTargetStopIntent(directory, intent); err != nil {
				return fmt.Errorf("publish Meta intent for %s: %w", member.NodeID, err)
			}
			intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
			if err != nil {
				return err
			}
			request, err = cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(directory), intentSHA, member.NodeID, existingRequest.CallerID)
			if err != nil {
				return err
			}
		}
		rpc := clusterruntime.HashiCorpTargetStopRPC{Endpoint: "http://" + addresses[index] + "/v1/control", RPC: cluster.RPCClientConfig{
			ClusterID: configs[index].ClusterID, NodeID: configs[index].NodeID,
			AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20,
		}}
		supervisors[member.NodeID] = clusterruntime.HashiCorpTargetStopSupervisor{
			Client: rpc, Request: request, CompletionDirectory: filepath.Join(completionRoot, member.NodeID), RequireInventory: true,
			CancelTarget: func(context.Context) error { return clusterruntime.ErrHashiCorpTargetStopAlreadyStopping },
			WaitTarget: func(waitCtx context.Context) (int, error) {
				select {
				case <-processes[index].done:
					if err := processes[index].exitError(); err != nil {
						return -1, err
					}
					return 0, nil
				case <-waitCtx.Done():
					return -1, waitCtx.Err()
				}
			},
			Now: func() time.Time { return time.Date(2026, 12, 6, 12, 7, 0, 0, time.UTC) },
		}
		stateDirectories[member.NodeID] = filepath.Join(directory, "hashicorp")
	}
	set, err := clusterruntime.NewHashiCorpTargetStopInventorySetWithStateDirectories(target, supervisors, stateDirectories, func() time.Time {
		return time.Date(2026, 12, 6, 12, 8, 0, 0, time.UTC)
	})
	if err != nil {
		return err
	}
	completions, err := set.RunAllStoppedThenInventory(ctx)
	if err != nil {
		return err
	}
	if len(completions) != len(target.Members) {
		return fmt.Errorf("got %d Meta target completions, want %d", len(completions), len(target.Members))
	}
	digest := completions[0].Completion.TargetStateInventorySHA256
	if digest == "" {
		return fmt.Errorf("Meta batch completion has empty inventory digest")
	}
	for _, completion := range completions[1:] {
		if completion.Completion.TargetStateInventorySHA256 != digest {
			return fmt.Errorf("Meta batch inventory digest differs for %s", completion.MemberID)
		}
	}
	t.Logf("Meta product target-stop batch inventory completed for %d members: digest=%s", len(completions), digest)
	return nil
}

type productNetNS struct {
	t          *testing.T
	ip         string
	bridge     string
	namespaces []string
	interfaces []string
	guardian   *exec.Cmd
	closeOnce  sync.Once
}

func newProductNetNS(t *testing.T, count int) *productNetNS {
	t.Helper()
	ip, err := exec.LookPath("ip")
	if err != nil {
		t.Skipf("product netns gate requires iproute2: %v", err)
	}
	if _, err := exec.LookPath("/bin/sh"); err != nil {
		t.Skipf("product netns gate requires /bin/sh: %v", err)
	}
	// PID-only names can collide with stale kernel objects after an interrupted
	// opt-in run. A short time token keeps repeated normal/race runs separate.
	token := fmt.Sprintf("%08x", uint32(time.Now().UnixNano())^uint32(os.Getpid()))
	h := &productNetNS{t: t, ip: ip, bridge: "cfspbr" + token}
	for i := 0; i < count; i++ {
		h.namespaces = append(h.namespaces, fmt.Sprintf("cfspns%s%d", token, i))
		h.interfaces = append(h.interfaces, fmt.Sprintf("cfspe%s%d", token, i))
	}
	t.Cleanup(h.close)
	h.startGuardian()
	h.run("link", "add", "name", h.bridge, "type", "bridge")
	h.run("addr", "add", "10.252.0.254/24", "dev", h.bridge)
	h.run("link", "set", h.bridge, "up")
	for i, namespace := range h.namespaces {
		h.run("netns", "add", namespace)
		host := fmt.Sprintf("cfspvh%s%d", token, i)
		peer := fmt.Sprintf("cfspvp%s%d", token, i)
		h.run("link", "add", host, "type", "veth", "peer", "name", peer)
		h.run("link", "set", host, "master", h.bridge)
		h.run("link", "set", host, "up")
		h.run("link", "set", peer, "netns", namespace)
		h.run("netns", "exec", namespace, "ip", "link", "set", peer, "name", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", "lo", "up")
		h.run("netns", "exec", namespace, "ip", "addr", "add", fmt.Sprintf("10.252.0.%d/24", i+1), "dev", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", h.interfaces[i], "up")
	}
	return h
}

func (h *productNetNS) address(index, port int) string {
	return net.JoinHostPort(fmt.Sprintf("10.252.0.%d", index+1), strconv.Itoa(port))
}

func (h *productNetNS) run(args ...string) {
	h.t.Helper()
	command := exec.Command(h.ip, args...)
	if output, err := command.CombinedOutput(); err != nil {
		h.t.Fatalf("ip %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
}

func (h *productNetNS) setBlocked(index int, blocked bool) {
	state := "up"
	if blocked {
		state = "down"
	}
	h.run("netns", "exec", h.namespaces[index], "ip", "link", "set", h.interfaces[index], state)
}

func (h *productNetNS) startGuardian() {
	start, err := metaRestartProcStartTime(os.Getpid())
	if err != nil {
		h.t.Fatalf("read test process start time: %v", err)
	}
	const script = `parent="$1"; start="$2"; bridge="$3"; shift 3; while kill -0 "$parent" 2>/dev/null; do if [ -r "/proc/$parent/stat" ]; then current="$(awk '{print $22}' "/proc/$parent/stat" 2>/dev/null)"; if [ -n "$current" ] && [ "$current" != "$start" ]; then exit 0; fi; fi; sleep 1; done; for ns in "$@"; do ip netns del "$ns" 2>/dev/null || true; done; ip link del "$bridge" 2>/dev/null || true`
	args := []string{"-eu", "-c", script, "compactfs-product-netns-guardian", strconv.Itoa(os.Getpid()), start, h.bridge}
	args = append(args, h.namespaces...)
	h.guardian = exec.Command("/bin/sh", args...)
	h.guardian.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := h.guardian.Start(); err != nil {
		h.t.Fatalf("start netns guardian: %v", err)
	}
}

func (h *productNetNS) close() {
	h.closeOnce.Do(func() {
		if h.guardian != nil && h.guardian.Process != nil {
			_ = syscall.Kill(-h.guardian.Process.Pid, syscall.SIGTERM)
			_, _ = h.guardian.Process.Wait()
		}
		for i := len(h.namespaces) - 1; i >= 0; i-- {
			_ = exec.Command(h.ip, "netns", "del", h.namespaces[i]).Run()
		}
		_ = exec.Command(h.ip, "link", "del", h.bridge).Run()
	})
}

func startProductNetNSProcess(t *testing.T, root, temp, name, binary string, args []string, namespace string) *metaRestartProcess {
	t.Helper()
	logPath := filepath.Join(root, name+".log")
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	commandArgs := append([]string{"netns", "exec", namespace, binary}, args...)
	command := exec.Command("ip", commandArgs...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	command.Stdout, command.Stderr = log, log
	process := &metaRestartProcess{name: name, root: root, cmd: command, log: log, done: make(chan struct{})}
	if err := command.Start(); err != nil {
		_ = log.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	process.startTime, err = metaRestartProcStartTime(command.Process.Pid)
	if err != nil {
		_ = command.Process.Kill()
		_ = command.Wait()
		_ = log.Close()
		t.Fatalf("record ownership of %s pid=%d: %v", name, command.Process.Pid, err)
	}
	go func() {
		err := command.Wait()
		process.mu.Lock()
		process.exitErr, process.exited = err, true
		process.mu.Unlock()
		close(process.done)
	}()
	t.Logf("started %s pid=%d netns=%s log=%s", name, command.Process.Pid, namespace, logPath)
	return process
}
