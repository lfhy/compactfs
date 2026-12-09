//go:build linux

package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMigrationReverseNativeServingRetainedCut is opt-in. It starts the real
// product Meta/Data processes on the control-copy reverse cut, reads back the
// target's pre-cut and post-closed files from the copied Data volumes, and
// SIGKILLs two serving coordinators. It does not prove cross-host behavior.
func TestMigrationReverseNativeServingRetainedCut(t *testing.T) {
	if os.Getenv("COMPACTFS_REVERSE_NATIVE_SERVING") != "1" {
		t.Skip("set COMPACTFS_REVERSE_NATIVE_SERVING=1 for the reverse native serving gate")
	}
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	sourceDB := os.Getenv("COMPACTFS_REVERSE_NATIVE_SERVING_AUTHORITY")
	fixture := os.Getenv("COMPACTFS_REVERSE_NATIVE_SERVING_FIXTURE")
	if binary == "" || sourceDB == "" || fixture == "" {
		t.Skip("set CPFS_META_RESTART_BINARY, COMPACTFS_REVERSE_NATIVE_SERVING_AUTHORITY and COMPACTFS_REVERSE_NATIVE_SERVING_FIXTURE")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	workRoot := os.Getenv("COMPACTFS_REVERSE_NATIVE_SERVING_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-reverse-serving-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("COMPACTFS_REVERSE_NATIVE_SERVING_KEEP") == "1"
	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
		if t.Failed() || keep {
			t.Logf("retained reverse serving artifacts: %s", root)
			return
		}
		_ = os.RemoveAll(root)
	})
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metaPorts := []int{reserveReverseServingPort(t), reserveReverseServingPort(t), reserveReverseServingPort(t)}
	dataPorts := []int{reserveReverseServingPort(t), reserveReverseServingPort(t), reserveReverseServingPort(t)}
	metaAddresses := make([]string, 3)
	for i := range metaAddresses {
		metaAddresses[i] = fmt.Sprintf("127.0.0.1:%d", metaPorts[i])
	}
	metaEndpoints := make([]string, 3)
	for i := range metaAddresses {
		metaEndpoints[i] = "http://" + metaAddresses[i]
	}
	members := "meta-1:1:100,meta-2:1:100,meta-3:1:100"
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("meta-%d", i)
		prepared := filepath.Join(root, name+"-prepared")
		runMetaRestartCLI(t, ctx, root, temp, name+"-prepare", binary,
			"server", "migration-authority-reverse", "prepare", "-c", emptyConfig,
			"--source", sourceDB, "--destination", prepared,
			"--node-id", name, "--peer-node-id", "raft:reverse-replay-raft",
			"--incarnation", "reverse-replay", "--epoch", "10",
			"--raft-cluster-id", "reverse-replay-raft", "--members", members)
		runMetaRestartCLI(t, ctx, root, temp, name+"-replay", binary,
			"server", "migration-authority-reverse", "replay-native", "-c", emptyConfig,
			"--destination", prepared,
			"--authority", filepath.Join(root, name, "authority"),
			"--metadata", filepath.Join(root, name, "namespace.db"))
	}
	for d := 1; d <= 3; d++ {
		dataName := fmt.Sprintf("data-%d", d)
		if err := copyReverseAuthorityTree(filepath.Join(fixture, dataName), filepath.Join(root, dataName)); err != nil {
			t.Fatalf("copy %s: %v", dataName, err)
		}
	}
	originalMeta, err := cluster.LoadConfig(filepath.Join(fixture, "meta-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("meta-%d", i)
		cfg, err := cluster.LoadConfig(filepath.Join(fixture, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.ReplicaID = name
		cfg.AuthEpoch = 10
		cfg.Incarnation = "reverse-replay"
		cfg.MetaServer = metaEndpoints[0]
		cfg.MetaServers = metaEndpoints
		if cfg.Consensus == nil {
			t.Fatal("fixture meta config has no consensus")
		}
		cfg.Consensus.Engine = "weighted-raft"
		cfg.Consensus.GroupID = "reverse-replay-raft"
		cfg.Consensus.Hashicorp = nil
		cfg.Consensus.Members = nil
		for j, endpoint := range metaEndpoints {
			cfg.Consensus.Members = append(cfg.Consensus.Members, cluster.ConsensusMember{
				ID: fmt.Sprintf("meta-%d", j+1), Endpoint: endpoint, Weight: 1, Priority: 100,
			})
		}
		body, err := clusterruntime.MarshalConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(root, "config"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "config", name+".json"), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	dataConfigs := make([]cluster.Config, 3)
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("data-%d", i)
		cfg, err := cluster.LoadConfig(filepath.Join(fixture, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		cfg.AuthEpoch = 9
		cfg.Incarnation = "generation"
		cfg.MetaServer = metaEndpoints[0]
		cfg.MetaServers = metaEndpoints
		body, err := clusterruntime.MarshalConfig(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "config", name+".json"), body, 0600); err != nil {
			t.Fatal(err)
		}
		dataConfigs[i-1] = cfg
	}
	metaArgs := make([][]string, 3)
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("meta-%d", i)
		state := filepath.Join(root, name)
		metaArgs[i-1] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(root, "config", name+".json"),
			"--listen", metaAddresses[i-1], "--advertise", metaEndpoints[i-1],
			"--metadata", filepath.Join(state, "namespace.db"), "--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--consensus-engine", "weighted-raft",
		}
	}
	metaProcesses := make([]*metaRestartProcess, 3)
	for i := range metaProcesses {
		metaProcesses[i] = startMetaRestartProcess(t, root, temp, fmt.Sprintf("meta-%d", i+1), binary, metaArgs[i])
		processes = append(processes, metaProcesses[i])
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("data-%d", i)
		dataProcesses[i-1] = startMetaRestartProcess(t, root, temp, name, binary, []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(root, "config", name+".json"),
			"--listen", fmt.Sprintf("127.0.0.1:%d", dataPorts[i-1]), "--advertise", fmt.Sprintf("http://127.0.0.1:%d", dataPorts[i-1]),
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", metaEndpoints[0],
		})
		processes = append(processes, dataProcesses[i-1])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 5 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, fmt.Sprintf("http://127.0.0.1:%d", dataPorts[i]), dataProcesses[i])
	}
	// The copied Data gate is still at epoch 9. Advance it through the product
	// gate endpoint before any epoch-10 ticket is issued.
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("data-%d", i)
		cfg := dataConfigs[i-1]
		if cfg.OwnKeys == nil {
			t.Fatalf("%s has no own keys", name)
		}
		if err := cluster.InstallAuthorityGate(ctx, clientHTTP, fmt.Sprintf("http://127.0.0.1:%d", dataPorts[i-1]), *cfg.OwnKeys, cluster.AuthorityGateState{
			Version: 1, ClusterID: cfg.ClusterID, NodeID: name, Epoch: 10, Incarnation: "reverse-replay",
		}); err != nil {
			t.Fatalf("advance %s authority gate: %v", name, err)
		}
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	clientConfig := clusterfs.ClientConfig{
		Server: leader.endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: originalMeta.ClusterID, NodeID: originalMeta.MetaNodeID,
		AccessKeyID: "client", SecretAccessKey: "cccccccccccccccccccccccccccccccc",
	}
	client, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	readMetaRestartFile(t, ctx, client, "authorized-first-start.bin", metaRestartPayload("Meta actual first-start baseline", 8192))
	readMetaRestartFile(t, ctx, client, "post-closed-rollback.bin", metaRestartPayload("post-closed started rollback serving", 16384))
	// Kill and restart two serving coordinators. The remaining two voters keep
	// quorum while one member is down.
	for round := 0; round < 2; round++ {
		index := leader.index
		metaProcesses[index].killNine(t)
		replacement := startMetaRestartProcess(t, root, temp, fmt.Sprintf("meta-%d-restart-%d", index+1, round+1), binary, metaArgs[index])
		processes = append(processes, replacement)
		metaProcesses[index] = replacement
		leader = waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
		_ = client.Close()
		clientConfig.Server = leader.endpoint
		client, err = clusterfs.Dial(ctx, clientConfig)
		if err != nil {
			t.Fatal(err)
		}
		readMetaRestartFile(t, ctx, client, "authorized-first-start.bin", metaRestartPayload("Meta actual first-start baseline", 8192))
		readMetaRestartFile(t, ctx, client, "post-closed-rollback.bin", metaRestartPayload("post-closed started rollback serving", 16384))
	}
}

func reserveReverseServingPort(t *testing.T) int {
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
