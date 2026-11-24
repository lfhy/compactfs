//go:build linux

package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaHashiCorpNetworkIsolationRealProcess is an opt-in command-layer
// gate. Each Meta is a separate product process. Its HTTP advertised endpoint
// stays directly reachable as a control/status path while the HashiCorp mTLS
// endpoint has an owned TCP relay. Blocking the Raft relay therefore proves
// the process remains alive and stale without relying on a same-process
// transport or a listener-port firewall rule.
func TestMetaHashiCorpNetworkIsolationRealProcess(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_PROCESS") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_PROCESS=1 for the HashiCorp process network gate")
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

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	workRoot := os.Getenv("CPFS_META_HASHICORP_PROCESS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatalf("create isolated work root %s: %v", workRoot, err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-hashicorp-process-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_HASHICORP_PROCESS_KEEP") == "1"
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
		}
		if t.Failed() || keep {
			t.Logf("retained HashiCorp process artifacts: %s", root)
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
	metaInternal := []string{reserve(), reserve(), reserve()}
	dataAddresses := []string{reserve(), reserve(), reserve()}
	hashicorpInternal := []string{reserve(), reserve(), reserve()}
	gatewayURL := "http://" + reserve()
	hashicorpRelays := make([]*metaPartitionRelay, 3)
	metaAddresses := make([]string, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range metaInternal {
		hashicorpRelays[i] = newMetaPartitionRelay(t, hashicorpInternal[i])
		relays = append(relays, hashicorpRelays[i])
		metaAddresses[i] = metaInternal[i]
		hashicorpAddresses[i] = hashicorpRelays[i].Address()
	}
	t.Logf("HashiCorp process endpoints http=%v hashicorp_internal=%v hashicorp_relay=%v", metaAddresses, hashicorpInternal, hashicorpAddresses)

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 0, len(metaAddresses))
	for i, address := range metaAddresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", "http://"+metaAddresses[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init through HashiCorp process relay: %s", strings.TrimSpace(string(initResult.stdout)))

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
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		p := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, p)
		return p
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	metaArgs := make([][]string, 3)
	for i := range metaInternal {
		name := fmt.Sprintf("meta-%d", i+1)
		state := filepath.Join(root, name)
		args := []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaInternal[i], "--advertise", "http://" + metaAddresses[i], "--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"), "--authority-directory", filepath.Join(state, "authority"),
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
	for i := range dataAddresses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataAddresses[i], dataProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	identity := load("client")
	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		var last error
		for time.Now().Before(deadline) && ctx.Err() == nil {
			candidates := []string{endpoint}
			if endpoint == "" {
				candidates = candidates[:0]
				for _, address := range metaAddresses {
					candidates = append(candidates, "http://"+address)
				}
			}
			for _, candidate := range candidates {
				dialCtx, stop := context.WithTimeout(ctx, 2*time.Second)
				client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{Server: candidate, DataRoute: "direct", HTTPClient: clientHTTP,
					ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
				stop()
				if err == nil {
					return client
				}
				last = err
			}
			time.Sleep(50 * time.Millisecond)
		}
		for i := 0; i < 3; i++ {
			status, statusErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[i], clientHTTP)
			exited, exitErr := processes[i].exitState()
			t.Logf("meta-%d status after dial failure: %+v err=%v exited=%t exitErr=%v", i+1, status, statusErr, exited, exitErr)
		}
		t.Fatalf("dial %s: %v", endpoint, last)
		return nil
	}
	client := dial("")
	baseline := metaRestartPayload("hashicorp process baseline", 1<<15)
	writeMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	_ = client.Close()

	follower := (leader.index + 1) % 3
	if follower == leader.index {
		follower = (follower + 1) % 3
	}
	hashicorpRelays[follower].SetBlocked(true)
	if metaProcesses[follower].hasExited() {
		t.Fatalf("isolated HashiCorp follower exited: %v", metaProcesses[follower].exitError())
	}
	followerBefore, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[follower], clientHTTP)
	if err != nil {
		t.Fatalf("read isolated follower status: %v", err)
	}
	client = dial("")
	majority := metaRestartPayload("hashicorp process majority", 1<<15)
	writeMetaRestartFile(t, ctx, client, "majority.bin", majority)
	readMetaRestartFile(t, ctx, client, "majority.bin", majority)
	_ = client.Close()
	leaderStatus, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[leader.index], clientHTTP)
	if err != nil {
		t.Fatal(err)
	}
	followerAfter, err := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[follower], clientHTTP)
	if err != nil {
		t.Fatalf("read isolated follower status after majority commit: %v", err)
	}
	if followerAfter.Last != followerBefore.Last || followerAfter.Applied != followerBefore.Applied {
		t.Fatalf("isolated HashiCorp follower advanced through blocked Raft relay: before=%+v after=%+v", followerBefore, followerAfter)
	}
	if err := hashicorpRelays[follower].WaitBlockedTraffic(5 * time.Second); err != nil {
		t.Fatalf("isolated HashiCorp follower relay observed no rejected traffic: %v", err)
	}
	hashicorpRelays[follower].SetBlocked(false)
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[follower], metaProcesses[follower], leaderStatus, clientHTTP)
	if err := hashicorpRelays[follower].WaitAccepted(5 * time.Second); err != nil {
		t.Fatalf("HashiCorp follower relay did not accept a new connection after restore: %v", err)
	}

	leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	for i := range hashicorpRelays {
		if i == leader.index {
			continue
		}
		hashicorpRelays[i].SetBlocked(true)
	}
	for i := range metaAddresses {
		status, statusErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[i], clientHTTP)
		t.Logf("meta-%d status with two HashiCorp relays blocked: %+v err=%v", i+1, status, statusErr)
	}
	deadline := time.Now().Add(10 * time.Second)
	lostLeader := false
	for time.Now().Before(deadline) {
		active := false
		for i := range metaAddresses {
			status, statusErr := readMetaRuntimeStatus(ctx, "http://"+metaAddresses[i], clientHTTP)
			if statusErr == nil && status.Active && status.Role == clustermeta.Leader {
				active = true
				break
			}
		}
		if !active {
			lostLeader = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	minorityCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	minorityClient, dialErr := clusterfs.Dial(minorityCtx, clusterfs.ClientConfig{Server: "http://" + metaAddresses[leader.index], DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID, AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey})
	minorityErr := dialErr
	if dialErr == nil {
		minorityFile, createErr := minorityClient.CreateData(minorityCtx, 1, "must-not-commit.bin", 0)
		minorityErr = createErr
		if createErr == nil {
			payload := metaRestartPayload("hashicorp minority must fail", 256)
			if n, err := minorityFile.WriteAt(minorityCtx, payload, 0); err != nil || n != len(payload) {
				if err != nil {
					minorityErr = err
				} else {
					minorityErr = fmt.Errorf("minority write returned %d bytes, want %d", n, len(payload))
				}
			}
			if minorityErr == nil {
				minorityErr = minorityFile.Sync(minorityCtx, true)
			}
			if closeErr := minorityFile.Close(minorityCtx); minorityErr == nil {
				minorityErr = closeErr
			}
		}
		_ = minorityClient.Close()
	}
	stop()
	if !lostLeader {
		t.Fatal("HashiCorp cluster retained an active leader after both peer relays were blocked")
	}
	for i := range hashicorpRelays {
		if i == leader.index {
			continue
		}
		if err := hashicorpRelays[i].WaitBlockedTraffic(5 * time.Second); err != nil {
			t.Fatalf("blocked HashiCorp peer relay %d observed no rejected traffic: %v", i, err)
		}
	}
	if minorityErr == nil {
		t.Fatal("HashiCorp leader acknowledged CreateData without a majority")
	}
	for i := range hashicorpRelays {
		hashicorpRelays[i].SetBlocked(false)
	}

	oldLeader := leader.index
	metaProcesses[oldLeader].terminate(t)
	metaProcesses[oldLeader] = nil
	newLeader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	if newLeader.index == oldLeader {
		t.Fatalf("old HashiCorp leader remained selected after termination: %+v", newLeader.status)
	}
	restarted := start(fmt.Sprintf("meta-%d-restarted", oldLeader+1), metaArgs[oldLeader]...)
	metaProcesses[oldLeader] = restarted
	waitMetaRuntimeProcessApplied(t, ctx, "http://"+metaAddresses[oldLeader], restarted, newLeader.status, clientHTTP)
	client = dial("")
	after := metaRestartPayload("hashicorp process after failover", 1<<15)
	readMetaRestartFile(t, ctx, client, "baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "majority.bin", majority)
	writeMetaRestartFile(t, ctx, client, "after.bin", after)
	readMetaRestartFile(t, ctx, client, "after.bin", after)
	_ = client.Close()
	for _, process := range processes {
		if process != nil {
			process.terminate(t)
		}
	}
	for _, address := range append(append(append([]string{}, metaInternal...), dataAddresses...), hashicorpInternal...) {
		waitMetaRestartPortFree(t, address, 10*time.Second)
	}
	for _, relay := range relays {
		relay.Close()
	}
}
