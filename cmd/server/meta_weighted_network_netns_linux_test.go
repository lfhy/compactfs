//go:build linux

package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// TestMetaWeightedNetworkIsolationNetNS runs the weighted Meta engine in
// three owned Linux network namespaces. It exercises a live follower loss,
// loss of the leader's majority, and old-leader replacement/rejoin through
// real veth isolation. This is an opt-in same-host gate, not cross-host or
// power-loss evidence.
func TestMetaWeightedNetworkIsolationNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_META_WEIGHTED_NETNS") != "1" {
		t.Skip("set COMPACTFS_META_WEIGHTED_NETNS=1 for the weighted product netns gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("weighted product netns gate requires root")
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
	workRoot := os.Getenv("CPFS_META_WEIGHTED_NETNS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-weighted-netns-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_WEIGHTED_NETNS_KEEP") == "1"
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
			t.Logf("retained weighted product netns artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove weighted product netns artifacts: %v", err)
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
	dataPorts := []int{reserveDistinct(), reserveDistinct(), reserveDistinct()}
	gatewayPort := reserveDistinct()
	addresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
	}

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
	t.Logf("weighted server init: %s", strings.TrimSpace(string(initResult.stdout)))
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
	t.Cleanup(func() { _ = gatewayHTTP.Close(); _ = gateway.Close() })

	metaArgs := make([][]string, 3)
	for i := range addresses {
		state := filepath.Join(root, fmt.Sprintf("meta-%d", i+1))
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%d.json", i+1)),
			"--listen", addresses[i], "--advertise", "http://" + addresses[i], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", "http://10.252.0.254:" + strconv.Itoa(gatewayPort), "--consensus-engine", "weighted-raft",
		}
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	for i := range metaProcesses {
		metaProcesses[i] = startProductNetNSProcess(t, root, temp, fmt.Sprintf("meta-%d", i+1), binary, metaArgs[i], netns.namespaces[i])
		processes = append(processes, metaProcesses[i])
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", "10.252.0.254:" + strconv.Itoa(dataPorts[i]), "--advertise", "http://10.252.0.254:" + strconv.Itoa(dataPorts[i]),
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s", "--meta-server", "http://" + addresses[0],
		})
		processes = append(processes, dataProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://10.252.0.254:"+strconv.Itoa(dataPorts[i]), dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	clientConfig := clusterfs.ClientConfig{DataRoute: "direct", HTTPClient: clientHTTP, ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey}

	follower := (leader.index + 1) % 3
	netns.setBlocked(follower, true)
	if metaProcesses[follower].hasExited() {
		t.Fatalf("isolated weighted follower exited: %v", metaProcesses[follower].exitError())
	}
	waitMetaRestartUnreachable(t, ctx, "http://"+addresses[follower], &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second})
	before, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatal(err)
	}
	majorityCtx, stopMajority := context.WithTimeout(ctx, 15*time.Second)
	clientConfig.Server = "http://" + addresses[leader.index]
	majorityClient, err := clusterfs.Dial(majorityCtx, clientConfig)
	if err != nil {
		stopMajority()
		t.Fatal(err)
	}
	majority := metaRestartPayload("weighted-netns-majority", 4096)
	writeMetaRestartFile(t, majorityCtx, majorityClient, "weighted-majority.bin", majority)
	_ = majorityClient.Close()
	stopMajority()
	after, err := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
	if err != nil || after.Last <= before.Last {
		t.Fatalf("weighted majority did not commit: before=%+v after=%+v err=%v", before, after, err)
	}
	netns.setBlocked(follower, false)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[follower], metaProcesses[follower], after, clientHTTP)

	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	for i := range metaProcesses {
		if i != leader.index {
			netns.setBlocked(i, true)
		}
	}
	for i := range metaProcesses {
		if i != leader.index && metaProcesses[i].hasExited() {
			t.Fatalf("isolated weighted follower %d exited before minority check: %v", i, metaProcesses[i].exitError())
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		status, statusErr := readMetaRuntimeStatus(ctx, "http://"+addresses[leader.index], clientHTTP)
		if statusErr == nil && !status.Active {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	minorityCtx, stopMinority := context.WithTimeout(ctx, 5*time.Second)
	clientConfig.Server = "http://" + addresses[leader.index]
	minorityClient, dialErr := clusterfs.Dial(minorityCtx, clientConfig)
	var minorityErr error = dialErr
	if dialErr == nil {
		_, minorityErr = minorityClient.CreateData(minorityCtx, 1, "weighted-no-majority.bin", 0)
		_ = minorityClient.Close()
	}
	stopMinority()
	if minorityErr == nil {
		t.Fatal("weighted minority acknowledged mutation")
	}
	for i := range metaProcesses {
		netns.setBlocked(i, false)
	}
	leader = waitMetaRuntimeLeader(t, ctx, addresses, metaProcesses, clientHTTP)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[leader.index], metaProcesses[leader.index])

	oldLeader := leader.index
	netns.setBlocked(oldLeader, true)
	if metaProcesses[oldLeader].hasExited() {
		t.Fatalf("isolated weighted old leader exited before replacement: %v", metaProcesses[oldLeader].exitError())
	}
	newLeader := waitMetaRuntimeLeaderExcept(t, ctx, addresses, metaProcesses, clientHTTP, oldLeader)
	waitMetaRestartProcessHealth(t, ctx, "http://"+addresses[newLeader.index], metaProcesses[newLeader.index])
	clientConfig.Server = "http://" + addresses[newLeader.index]
	replacementClient, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	replacement := metaRestartPayload("weighted-netns-replacement", 4096)
	writeMetaRestartFile(t, ctx, replacementClient, "weighted-replacement.bin", replacement)
	_ = replacementClient.Close()
	replacementStatus, err := readMetaRuntimeStatus(ctx, "http://"+addresses[newLeader.index], clientHTTP)
	if err != nil {
		t.Fatalf("read replacement status after commit: %v", err)
	}

	// Keep the old weighted leader alive across replacement. Once its veth is
	// restored, the first authenticated mutation against that stale endpoint
	// must fail closed and must not advance its applied/committed cut beyond the
	// replacement. This is a product-process stale-writer check; the Authority
	// and HashiCorp variants have separate coverage.
	netns.setBlocked(oldLeader, false)
	if metaProcesses[oldLeader].hasExited() {
		t.Fatalf("weighted old leader exited before stale-writer probe: %v", metaProcesses[oldLeader].exitError())
	}
	staleBefore, err := readMetaRuntimeStatus(ctx, "http://"+addresses[oldLeader], clientHTTP)
	if err != nil {
		t.Fatalf("read weighted stale leader before rejected mutation: %v", err)
	}
	if staleBefore.Last > replacementStatus.Last || staleBefore.Committed > replacementStatus.Committed || staleBefore.Applied > replacementStatus.Applied {
		t.Fatalf("weighted stale leader advanced beyond replacement before probe: stale=%+v replacement=%+v", staleBefore, replacementStatus)
	}
	staleCtx, stopStale := context.WithTimeout(ctx, 5*time.Second)
	staleClient, staleDialErr := clusterfs.Dial(staleCtx, clusterfs.ClientConfig{
		Server: "http://" + addresses[oldLeader], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
	})
	var staleWriteErr error = staleDialErr
	if staleDialErr == nil {
		_, staleWriteErr = staleClient.CreateData(staleCtx, 1, "weighted-live-stale.bin", 0)
		_ = staleClient.Close()
	}
	stopStale()
	if staleWriteErr == nil {
		t.Fatal("weighted reconnected stale leader acknowledged a mutation")
	}
	staleAfter, err := readMetaRuntimeStatus(ctx, "http://"+addresses[oldLeader], clientHTTP)
	if err != nil {
		t.Fatalf("read weighted stale leader after rejected mutation: %v", err)
	}
	if staleAfter.Last > replacementStatus.Last || staleAfter.Committed > replacementStatus.Committed || staleAfter.Applied > replacementStatus.Applied {
		t.Fatalf("weighted stale leader advanced beyond replacement: stale=%+v replacement=%+v err=%v", staleAfter, replacementStatus, staleWriteErr)
	}
	t.Logf("weighted live stale write rejected: before=%+v after=%+v replacement=%+v err=%v", staleBefore, staleAfter, replacementStatus, staleWriteErr)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[oldLeader], metaProcesses[oldLeader], replacementStatus, clientHTTP)

	// Retain the original SIGKILL/reopen leg after the live stale probe.
	metaProcesses[oldLeader].killNine(t)
	metaProcesses[oldLeader] = nil
	restarted := startProductNetNSProcess(t, root, temp, "meta-restarted", binary, metaArgs[oldLeader], netns.namespaces[oldLeader])
	processes = append(processes, restarted)
	metaProcesses[oldLeader] = restarted
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+addresses[oldLeader], restarted, replacementStatus, clientHTTP)
	clientConfig.Server = "http://" + addresses[newLeader.index]
	reader, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	readMetaRestartFile(t, ctx, reader, "weighted-majority.bin", majority)
	readMetaRestartFile(t, ctx, reader, "weighted-replacement.bin", replacement)
	_ = reader.Close()
}
