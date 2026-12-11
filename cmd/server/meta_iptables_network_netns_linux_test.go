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
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// TestMetaHashiCorpIptablesNetworkIsolationNetNS runs the product Meta command in
// three owned Linux network namespaces. The test is opt-in because it needs
// root, iproute2 and iptables. It drops only the independently configured
// HashiCorp Raft TCP ports for a live follower, then both follower ports, and
// finally the old leader port; HTTP status and health remain reachable. All
// failures are real namespace-level firewall isolation, not an in-process
// relay or a veth-down shortcut.
func TestMetaHashiCorpIptablesNetworkIsolationNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_IPTABLES_NETNS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_IPTABLES_NETNS=1 for the product netns gate")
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
	keep := os.Getenv("CPFS_META_HASHICORP_IPTABLES_NETNS_KEEP") == "1"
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
	httpPort := reserveDistinct()
	hashicorpPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	dataPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	gatewayPort := reserveDistinct()
	addresses := make([]string, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
		hashicorpAddresses[i] = netns.address(i, hashicorpPorts[i])
	}
	t.Logf("product netns HTTP=%v HashiCorp=%v", addresses, hashicorpAddresses)
	firewall := newHashiIptablesFirewall(t, netns, hashicorpPorts)
	defer firewall.close(t)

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
	metaArgs := make([][]string, 3)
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
	baselineCtx, stopBaseline := context.WithTimeout(ctx, 15*time.Second)
	baselineClient, err := clusterfs.Dial(baselineCtx, clusterfs.ClientConfig{Server: "http://" + addresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	if err != nil {
		stopBaseline()
		t.Fatalf("dial leader for baseline write: %v", err)
	}
	baseline := metaRestartPayload("iptables-baseline", 4096)
	writeMetaRestartFile(t, baselineCtx, baselineClient, "iptables-baseline.bin", baseline)
	readMetaRestartFile(t, baselineCtx, baselineClient, "iptables-baseline.bin", baseline)
	_ = baselineClient.Close()
	stopBaseline()

	// The first HashiCorp Raft-port firewall fault leaves a live follower stale while its two peers can
	// still commit. The HTTP endpoint remains reachable while the independent
	// Raft port is blocked, proving transport isolation rather than HTTP outage.
	follower := (leader.index + 1) % 3
	followerBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[follower], clientHTTP)
	if err != nil {
		t.Fatalf("read isolated follower status before DROP: %v", err)
	}
	firewall.block(follower)
	if metaProcesses[follower].hasExited() {
		t.Fatalf("isolated follower exited: %v", metaProcesses[follower].exitError())
	}
	client := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	if _, err := readMetaRuntimeStatus(ctx, "http://"+addresses[follower], client); err != nil {
		t.Fatalf("isolated follower HTTP /replicaz became unavailable: %v", err)
	}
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
	followerAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[follower], clientHTTP)
	if err != nil {
		t.Fatalf("read isolated follower status after majority write: %v", err)
	}
	if followerAfter.Last != followerBefore.Last || followerAfter.Committed != followerBefore.Committed || followerAfter.Applied != followerBefore.Applied || followerAfter.HeadHash != followerBefore.HeadHash {
		t.Fatalf("isolated follower advanced despite Raft-port DROP: before=%+v after=%+v", followerBefore, followerAfter)
	}
	firewall.requireTraffic(t, follower)
	firewall.allow(follower)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[follower], metaProcesses[follower], leaderAfter, clientHTTP)

	// Block both followers. A lone leader must lose Active and reject a
	// mutation. After restoration, pause a writer after RF3 publication but
	// before its namespace mapping commit, then isolate its leader.
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	for i := range metaProcesses {
		if i != leader.index {
			firewall.block(i)
		}
	}
	for i := range metaProcesses {
		if i != leader.index && metaProcesses[i].hasExited() {
			t.Fatalf("iptables-isolated follower %d exited before minority check: %v", i, metaProcesses[i].exitError())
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
	leaderCutBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatalf("read no-majority leader cut: %v", err)
	}
	firewall.requireTraffic(t, (leader.index+1)%3)
	firewall.requireTraffic(t, (leader.index+2)%3)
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
	leaderCutAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatalf("read no-majority leader cut after rejected write: %v", err)
	}
	if leaderCutAfter.Last != leaderCutBefore.Last || leaderCutAfter.Committed != leaderCutBefore.Committed || leaderCutAfter.Applied != leaderCutBefore.Applied || leaderCutAfter.HeadHash != leaderCutBefore.HeadHash {
		t.Fatalf("no-majority write changed leader cut: before=%+v after=%+v err=%v", leaderCutBefore, leaderCutAfter, minorityErr)
	}
	// The production rollout must not stop a serving source merely because its
	// HTTP endpoints are still reachable. Bind a synthetic migration source to
	// this exact cluster/engine and require the same fresh quorum-backed status
	// that a production preflight consumes. With both followers partitioned, the
	// live leader is inactive and this read-only gate must be no-go.
	sourceCut := clustermeta.MigrationCut{ClusterID: identity.ClusterID, Engine: clustermeta.EngineHashiCorpRaft}
	rolloutProbe := &migrationRolloutCommand{sourceAuthorityConfig: filepath.Join(credentials, "admin.json")}
	if err := rolloutProbe.checkSourceAuthorityQuorum(ctx, clustermeta.AuthorityMigrationManifest{Source: sourceCut}); err == nil || !strings.Contains(err.Error(), "source Authority quorum preflight refused") {
		t.Fatalf("production rollout source quorum gate did not fail closed on a no-majority cluster: %v", err)
	}
	for i := range metaProcesses {
		firewall.allow(i)
	}
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[leader.index], metaProcesses[leader.index])
	if err := rolloutProbe.checkSourceAuthorityQuorum(ctx, clustermeta.AuthorityMigrationManifest{Source: sourceCut}); err != nil {
		t.Fatalf("production rollout source quorum gate rejected restored majority: %v", err)
	}
	paused := prepareHashiCorpPausedWriter(t, ctx, "http://"+addresses[leader.index], credentials, root, clientHTTP)
	oldLeader := leader.index
	// Keep the old service alive while its HashiCorp Raft port is blocked. Its process must
	// not be able to turn the lost quorum into a committed lease release.
	firewall.block(oldLeader)
	if metaProcesses[oldLeader].hasExited() {
		t.Fatalf("paused writer leader exited while isolated: %v", metaProcesses[oldLeader].exitError())
	}
	fenceCtx, stopFence := context.WithDeadline(ctx, paused.record.Expires)
	defer stopFence()
	newLeader := waitMetaRuntimeLeaderExcept(t, fenceCtx, addresses, metaProcesses, clientHTTP, oldLeader)
	if newLeader.index == oldLeader {
		t.Fatal("isolated old leader remained selected")
	}
	firewall.requireTraffic(t, oldLeader)
	// Authority.Active precedes activation FenceAll and Files publication.
	// The product health endpoint requires the actual Files service, a current
	// quorum check and healthy Data; only then take one fresh durable List.
	waitMetaRestartProcessHealth(t, fenceCtx, "http://"+addresses[newLeader.index], metaProcesses[newLeader.index])
	paused.assertOldSessionFenced(t, fenceCtx, "http://"+addresses[newLeader.index])
	paused.assertReplacement(t, fenceCtx, "http://"+addresses[newLeader.index])
	newLeader.status, err = readMetaRuntimeStatus(ctx, "http://"+addresses[newLeader.index], clientHTTP)
	if err != nil {
		t.Fatal(err)
	}
	// Reconnect the still-live old process before it has caught up. A direct
	// client request to that endpoint must fail closed in the stale term and
	// must not advance beyond the replacement's committed cut. This exercises
	// the product service and HTTP/Raft transport, rather than only Authority.
	firewall.allow(oldLeader)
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
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	waitHashiIptablesExact(t, ctx, addresses, metaProcesses, clientHTTP, leader.status)
	reader, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: "http://" + addresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	if err != nil {
		t.Fatalf("dial final readback client: %v", err)
	}
	readMetaRestartFile(t, ctx, reader, "iptables-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, reader, "netns-majority.bin", metaRestartPayload("netns-majority", 4096))
	_ = reader.Close()
	if os.Getenv("CPFS_IPTABLES_ASYMMETRIC") == "1" {
		assertHashiIptablesAsymmetric(t, ctx, addresses, metaProcesses, firewall, clientHTTP, identity)
	}
}

func waitHashiIptablesExact(t *testing.T, ctx context.Context, addresses []string, processes []*metaRestartProcess, client *http.Client, want clustermeta.Status) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		all := true
		for i, endpoint := range addresses {
			if processes[i] == nil || processes[i].hasExited() {
				all = false
				break
			}
			got, err := readMetaRuntimeStatus(ctx, "http://"+endpoint, client)
			if err != nil || got.Last != want.Last || got.Committed != want.Committed || got.Applied != want.Applied || got.HeadHash != want.HeadHash {
				all = false
				break
			}
		}
		if all {
			t.Logf("HashiCorp iptables partition exact convergence: last=%d committed=%d applied=%d head=%s", want.Last, want.Committed, want.Applied, want.HeadHash)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("HashiCorp iptables cluster did not exactly converge to leader cut: want=%+v", want)
}

// assertHashiIptablesAsymmetric appends one-way partition phases to the real
// iptables gate. Both directions must be refused without advancing the
// committed state, and the cluster must be usable again once the rule is
// removed. A write accepted during a one-way partition would be a split-brain
// commit even though the symmetric gate already rejects full isolation.
func assertHashiIptablesAsymmetric(t *testing.T, ctx context.Context, addresses []string, processes []*metaRestartProcess, firewall *hashiIptablesFirewall, httpClient *http.Client, identity cluster.Config) {
	t.Helper()
	status := func(index int) clustermeta.Status {
		t.Helper()
		got, err := readMetaRuntimeStatus(ctx, "http://"+addresses[index], httpClient)
		if err != nil {
			t.Fatalf("read asymmetric status %d: %v", index, err)
		}
		return got
	}
	probe := func(index int, name string) error {
		callCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		client, err := clusterfs.Dial(callCtx, clusterfs.ClientConfig{Server: "http://" + addresses[index], DataRoute: "direct", HTTPClient: httpClient,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
		if err != nil {
			return err
		}
		_, writeErr := client.CreateData(callCtx, 1, name, 0)
		_ = client.Close()
		return writeErr
	}
	writeAndRead := func(index int, name string, body []byte) {
		t.Helper()
		callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		client, err := clusterfs.Dial(callCtx, clusterfs.ClientConfig{Server: "http://" + addresses[index], DataRoute: "direct", HTTPClient: httpClient,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
		if err != nil {
			t.Fatalf("dial asymmetric writer %d: %v", index, err)
		}
		defer client.Close()
		writeMetaRestartFile(t, callCtx, client, name, body)
		readMetaRestartFile(t, callCtx, client, name, body)
	}

	// Phase 1: the leader may receive but cannot send to any peer Raft port.
	// It cannot replicate a new entry, and the other two voters elect a
	// higher term from which it must step down once it hears their vote.
	leader := waitMetaRuntimeLeader(t, ctx, addresses, processes, httpClient)
	before := status(leader.index)
	firewall.blockOutbound(leader.index)
	writeErr := probe(leader.index, "asym-outbound-rejected.bin")
	if writeErr == nil {
		t.Fatal("outbound-isolated leader acknowledged a mutation")
	}
	after := status(leader.index)
	if after.Committed != before.Committed || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
		firewall.allow(leader.index)
		t.Fatalf("outbound-isolated leader advanced committed state: before=%+v after=%+v err=%v", before, after, writeErr)
	}
	// Keep the one-way partition in place until the peers have actually
	// elected a higher term; healing earlier would only prove a timeout.
	replacement := waitMetaRuntimeLeaderExcept(t, ctx, addresses, processes, httpClient, leader.index)
	if replacement.index == leader.index {
		firewall.allow(leader.index)
		t.Fatal("outbound-isolated leader remained selected")
	}
	if replacement.status.Term <= before.Term {
		firewall.allow(leader.index)
		t.Fatalf("replacement term=%d did not advance beyond isolated term=%d", replacement.status.Term, before.Term)
	}
	firewall.allow(leader.index)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[replacement.index], processes[replacement.index])
	writeAndRead(replacement.index, "asym-outbound-committed.bin", metaRestartPayload("asym-outbound-committed", 4096))
	replacementStatus := status(replacement.index)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[leader.index], processes[leader.index], replacementStatus, httpClient)
	t.Logf("outbound-only partition rejected term=%d node=%s write (%v) and replacement node=%s advanced to term=%d last=%d",
		before.Term, before.NodeID, writeErr, replacementStatus.NodeID, replacementStatus.Term, replacementStatus.Last)

	// Phase 2: the leader sends normally but every inbound packet from a peer on
	// an established connection is dropped, including replies that arrive on the
	// leader's ephemeral dial port rather than its Raft listener. It keeps the
	// role while its committed/applied cutting edge stalls, so a write must be
	// refused for lack of quorum rather than acknowledged local.
	leader = waitMetaRuntimeLeader(t, ctx, addresses, processes, httpClient)
	before = status(leader.index)
	firewall.blockReplies(leader.index)
	writeErr = probe(leader.index, "asym-inbound-rejected.bin")
	if writeErr == nil {
		firewall.allow(leader.index)
		t.Fatal("inbound-isolated leader acknowledged a mutation")
	}
	after = status(leader.index)
	if after.Committed != before.Committed || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
		firewall.allow(leader.index)
		t.Fatalf("inbound-isolated leader advanced committed state: before=%+v after=%+v err=%v", before, after, writeErr)
	}
	firewall.allow(leader.index)
	// Losing every inbound packet can also make raft declare the transport
	// dead and step the member down. Either outcome is legal; the resumed
	// write must go through whichever member now holds a published leadership,
	// never through an assumed index.
	resumed := waitMetaRuntimeLeader(t, ctx, addresses, processes, httpClient)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[resumed.index], processes[resumed.index])
	writeAndRead(resumed.index, "asym-inbound-resumed.bin", metaRestartPayload("asym-inbound-resumed", 4096))
	readerCtx, stopReader := context.WithTimeout(ctx, 10*time.Second)
	defer stopReader()
	reader, err := clusterfs.Dial(readerCtx, clusterfs.ClientConfig{Server: "http://" + addresses[resumed.index], DataRoute: "direct", HTTPClient: httpClient,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	if err != nil {
		t.Fatalf("dial asymmetric absence reader: %v", err)
	}
	defer reader.Close()
	if entry, lookupErr := reader.Lookup(readerCtx, 1, "asym-inbound-rejected.bin"); lookupErr == nil || entry.Inode != 0 {
		t.Fatalf("inbound-isolated rejected write left a visible entry: %+v err=%v", entry, lookupErr)
	}
	t.Logf("inbound-only partition rejected write (%v) on node=%s term=%d; committed=%d applied=%d unchanged, resumed leader=%s term=%d", writeErr, before.NodeID, before.Term, before.Committed, before.Applied, resumed.status.NodeID, resumed.status.Term)
}

type hashiIptablesFirewall struct {
	netns    *productNetNS
	ports    []int
	chain    string
	iptables string
	blocked  map[int]bool
}

func newHashiIptablesFirewall(t *testing.T, netns *productNetNS, ports []int) *hashiIptablesFirewall {
	t.Helper()
	iptables, err := exec.LookPath("iptables")
	if err != nil {
		t.Skipf("HashiCorp iptables netns gate requires iptables: %v", err)
	}
	if len(ports) != len(netns.namespaces) || len(ports) < 3 {
		t.Fatalf("invalid dynamic HashiCorp port set: %v", ports)
	}
	chain := fmt.Sprintf("CFPS%s", strconv.FormatUint(uint64(time.Now().UnixNano())^uint64(os.Getpid()), 16))
	if len(chain) > 28 {
		chain = chain[:28]
	}
	f := &hashiIptablesFirewall{netns: netns, ports: append([]int(nil), ports...), chain: chain, iptables: iptables, blocked: make(map[int]bool)}
	// Probe only inside an owned namespace; never inspect or mutate host-global rules.
	probe := exec.Command(netns.ip, "netns", "exec", netns.namespaces[0], iptables, "-w", "5", "-L", "-n")
	if output, err := probe.CombinedOutput(); err != nil {
		t.Skipf("HashiCorp iptables netns gate unavailable inside namespace: %v: %s", err, strings.TrimSpace(string(output)))
	}
	for i := range netns.namespaces {
		f.run(t, i, "-N", chain)
		f.run(t, i, "-I", "INPUT", "1", "-j", chain)
		f.run(t, i, "-I", "OUTPUT", "1", "-j", chain)
	}
	return f
}

func (f *hashiIptablesFirewall) run(t *testing.T, index int, args ...string) {
	t.Helper()
	cmdArgs := []string{"netns", "exec", f.netns.namespaces[index], f.iptables, "-w", "5"}
	cmdArgs = append(cmdArgs, args...)
	out, err := exec.Command(f.netns.ip, cmdArgs...).CombinedOutput()
	if err != nil {
		t.Fatalf("iptables namespace=%d %s: %v: %s", index, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
}

func (f *hashiIptablesFirewall) block(index int) {
	if f.blocked[index] {
		return
	}
	for peer := range f.netns.namespaces {
		if peer == index {
			continue
		}
		local := fmt.Sprintf("10.252.0.%d", index+1)
		remote := fmt.Sprintf("10.252.0.%d", peer+1)
		f.run(f.netns.t, index, "-A", f.chain, "-p", "tcp", "-s", remote, "-d", local, "--dport", strconv.Itoa(f.ports[index]), "-j", "DROP")
		f.run(f.netns.t, index, "-A", f.chain, "-p", "tcp", "-s", local, "-d", remote, "--dport", strconv.Itoa(f.ports[peer]), "-j", "DROP")
	}
	f.blocked[index] = true
}

func (f *hashiIptablesFirewall) allow(index int) {
	if !f.blocked[index] {
		return
	}
	f.run(f.netns.t, index, "-F", f.chain)
	f.blocked[index] = false
}

// blockOutbound drops only traffic this namespace sends to a peer Raft port.
// Peer heartbeats and RequestVote still reach it, so the isolated member can
// observe a higher term and step down even though it cannot replicate.
func (f *hashiIptablesFirewall) blockOutbound(index int) {
	if f.blocked[index] {
		return
	}
	local := fmt.Sprintf("10.252.0.%d", index+1)
	for peer := range f.netns.namespaces {
		if peer == index {
			continue
		}
		remote := fmt.Sprintf("10.252.0.%d", peer+1)
		f.run(f.netns.t, index, "-A", f.chain, "-p", "tcp", "-s", local, "-d", remote, "--dport", strconv.Itoa(f.ports[peer]), "-j", "DROP")
	}
	f.blocked[index] = true
}

// blockReplies drops inbound established-connection traffic from peer
// addresses. A leader dials followers from an ephemeral local port, so a rule
// keyed on the Raft listener port would never match the replies it needs to
// lose; conntrack matches the whole established flow. Outbound requests still
// leave and followers still see a live leader, but this member can never
// confirm a majority commit.
func (f *hashiIptablesFirewall) blockReplies(index int) {
	if f.blocked[index] {
		return
	}
	local := fmt.Sprintf("10.252.0.%d", index+1)
	for peer := range f.netns.namespaces {
		if peer == index {
			continue
		}
		remote := fmt.Sprintf("10.252.0.%d", peer+1)
		f.run(f.netns.t, index, "-A", f.chain, "-p", "tcp", "-s", remote, "-d", local, "-m", "conntrack", "--ctstate", "ESTABLISHED", "-j", "DROP")
	}
	f.blocked[index] = true
}

func (f *hashiIptablesFirewall) requireTraffic(t *testing.T, index int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		out, err := exec.Command(f.netns.ip, "netns", "exec", f.netns.namespaces[index], f.iptables, "-w", "5", "-L", f.chain, "-v", "-n").CombinedOutput()
		if err != nil {
			t.Fatalf("iptables counter query namespace=%d: %v: %s", index, err, strings.TrimSpace(string(out)))
		}
		packets := 0
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			value, parseErr := strconv.Atoi(fields[0])
			if parseErr == nil && value >= 0 {
				packets += value
			}
		}
		if packets > 0 {
			t.Logf("iptables chain=%s namespace=%d DROP packets=%d", f.chain, index, packets)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("iptables chain=%s namespace=%d saw no DROP packets", f.chain, index)
}

func (f *hashiIptablesFirewall) remove(t *testing.T, index int) {
	// The probe namespace has no tracked chain after this helper; tolerate a missing chain.
	for _, hook := range []string{"INPUT", "OUTPUT"} {
		cmd := exec.Command(f.netns.ip, "netns", "exec", f.netns.namespaces[index], f.iptables, "-w", "5", "-D", hook, "-j", f.chain)
		if output, err := cmd.CombinedOutput(); err != nil && !strings.Contains(string(output), "No chain/target/match") {
			t.Fatalf("remove iptables hook namespace=%d hook=%s: %v: %s", index, hook, err, strings.TrimSpace(string(output)))
		}
	}
	cmd := exec.Command(f.netns.ip, "netns", "exec", f.netns.namespaces[index], f.iptables, "-w", "5", "-F", f.chain)
	if output, err := cmd.CombinedOutput(); err != nil && !strings.Contains(string(output), "No chain/target/match") {
		t.Fatalf("flush iptables chain namespace=%d: %v: %s", index, err, strings.TrimSpace(string(output)))
	}
	cmd = exec.Command(f.netns.ip, "netns", "exec", f.netns.namespaces[index], f.iptables, "-w", "5", "-X", f.chain)
	if output, err := cmd.CombinedOutput(); err != nil && !strings.Contains(string(output), "No chain/target/match") {
		t.Fatalf("delete iptables chain namespace=%d: %v: %s", index, err, strings.TrimSpace(string(output)))
	}
}

func (f *hashiIptablesFirewall) close(t *testing.T) {
	t.Helper()
	for i := range f.netns.namespaces {
		f.remove(t, i)
	}
}
