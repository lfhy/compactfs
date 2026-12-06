package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

type authRaftTestNode struct {
	config cluster.Config
	server AuthServer
	url    string
	cancel context.CancelFunc
	done   chan error
}

func startAuthRaftTestNode(t *testing.T, n *authRaftTestNode) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	n.cancel, n.done = cancel, make(chan error, 1)
	go func() { n.done <- n.server.Run(ctx) }()
}

func stopAuthRaftTestNode(t *testing.T, n *authRaftTestNode) {
	t.Helper()
	if n.cancel == nil {
		return
	}
	n.cancel()
	n.cancel = nil
	select {
	case err := <-n.done:
		if err != nil {
			t.Error("Auth consensus stop:", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Auth consensus did not join runtime shutdown")
	}
}

func waitAuthRaftTestLeader(t *testing.T, nodes []*authRaftTestNode) int {
	t.Helper()
	client := &http.Client{Timeout: 300 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range nodes {
			if n.cancel == nil {
				continue
			}
			response, err := client.Get(n.url + "/healthz")
			if err == nil {
				response.Body.Close()
				if response.StatusCode == http.StatusOK {
					return i
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("weighted Auth quorum failed to activate a leader")
	return -1
}

func authRaftTestClient(t *testing.T, endpoint string, identity cluster.Config, ak, sk string) *clusterauth.Client {
	t.Helper()
	client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: endpoint, Epoch: identity.AuthEpoch, Incarnation: identity.Incarnation, Timeout: 500 * time.Millisecond, RPC: cluster.RPCClientConfig{ClusterID: identity.ClusterID, AccessKeyID: ak, SecretAccessKey: sk}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

func TestAuthRaftEmptyMembershipUsesSelfAndConsumedBootstrapCannotRevote(t *testing.T) {
	directory := initializedCluster(t)
	path := filepath.Join(directory, "auth.json")
	cfg, err := cluster.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	clusterruntime.ResolveBootstrap(&cfg, path)
	cfg.Consensus.Members = nil
	address := backupFreeAddress(t)
	_, portText, _ := net.SplitHostPort(address)
	var port int
	fmt.Sscan(portText, &port)
	node := &authRaftTestNode{config: cfg, url: "http://" + address, server: AuthServer{Identity: cfg, StatePath: filepath.Join(t.TempDir(), "node", "state.db"), Host: "127.0.0.1", Port: port}}
	startAuthRaftTestNode(t, node)
	t.Cleanup(func() { stopAuthRaftTestNode(t, node) })
	waitAuthRaftTestLeader(t, []*authRaftTestNode{node})
	if _, err = os.Stat(cfg.Consensus.BootstrapFile); !os.IsNotExist(err) {
		t.Fatal("initial voter image was not durably consumed", err)
	}
	stopAuthRaftTestNode(t, node)
	if err = os.RemoveAll(filepath.Dir(node.server.StatePath)); err != nil {
		t.Fatal(err)
	}
	startAuthRaftTestNode(t, node)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, getErr := client.Get(node.url + "/healthz")
		if getErr == nil {
			response.Body.Close()
			if response.StatusCode != http.StatusServiceUnavailable {
				t.Fatal("empty disk reused the consumed initial voting identity")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("recovery-only self did not start diagnostic listener", getErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
	admin, err := cluster.LoadConfig(filepath.Join(directory, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	rpc := authRaftTestClient(t, node.url, cfg, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err = rpc.Catalog(context.Background()); err == nil {
		t.Fatal("single recovering replica served account data without a quorum certificate")
	}
}

func TestAuthServerRunOwnsMigrationOperationSession(t *testing.T) {
	directory := initializedCluster(t)
	cfg, err := cluster.LoadConfig(filepath.Join(directory, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	clusterruntime.ResolveBootstrap(&cfg, filepath.Join(directory, "auth.json"))
	cfg.Consensus.Members = nil
	address := backupFreeAddress(t)
	_, portText, _ := net.SplitHostPort(address)
	var port int
	if _, err := fmt.Sscan(portText, &port); err != nil {
		t.Fatal(err)
	}
	node := &authRaftTestNode{config: cfg, url: "http://" + address, server: AuthServer{
		Identity: cfg, StatePath: filepath.Join(t.TempDir(), "node", "state.db"), Host: "127.0.0.1", Port: port,
	}}
	startAuthRaftTestNode(t, node)
	t.Cleanup(func() { stopAuthRaftTestNode(t, node) })
	waitAuthRaftTestLeader(t, []*authRaftTestNode{node})
	admin, err := cluster.LoadConfig(filepath.Join(directory, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, err := cluster.DialRPC(ctx, node.url+clusterauth.ControlPath, cluster.RPCClientConfig{
		ClusterID: cfg.ClusterID, NodeID: clusterauth.NodeID, AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var status cm.Status
	response, err := http.Get(node.url + "/replicaz")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		_ = response.Body.Close()
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if !status.Active || status.Last == 0 || status.Last != status.Committed || status.Committed != status.Applied {
		t.Fatalf("Auth did not expose a stable migration source cut: %+v", status)
	}
	fence := cm.MigrationFence{
		Format: "compactfs-authority-migration-fence", FormatVersion: 1,
		MigrationID: strings.Repeat("1", 32), AuthorityMigrationID: strings.Repeat("2", 32), NativeMigrationID: strings.Repeat("3", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1},
		Source: cm.MigrationCut{Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
			ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch,
			Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash},
	}
	var fenced cm.MigrationAdminResult
	if err := client.Call(ctx, cm.MethodMigrationFence, cm.MigrationFenceRequest{Fence: fence}, &fenced); err != nil {
		t.Fatalf("real AuthServer fence: %v", err)
	}
	if fenced.Fence == nil || *fenced.Fence != fence || !fenced.Quiesced {
		t.Fatalf("real AuthServer fence response=%+v", fenced)
	}
	token := strings.Repeat("a", 64)
	var began cm.MigrationAdminResult
	if err := client.Call(ctx, cm.MethodMigrationOperationBegin, cm.MigrationOperationBeginRequest{MigrationID: fence.MigrationID, Token: token}, &began); err != nil {
		t.Fatalf("real AuthServer operation begin: %v", err)
	}
	if began.Operation == nil || began.Operation.Token != token || began.Fence == nil || began.Fence.OperationToken != token {
		t.Fatalf("real AuthServer begin response=%+v", began)
	}
	operation := *began.Operation
	var held cm.MigrationAdminResult
	if err := client.Call(ctx, cm.MethodMigrationStatus, struct{}{}, &held); err != nil {
		t.Fatalf("real AuthServer held status: %v", err)
	}
	if held.Operation == nil || held.Operation.Token != token {
		t.Fatalf("real AuthServer did not retain operation hold: %+v", held)
	}
	var ended cm.MigrationAdminResult
	if err := client.Call(ctx, cm.MethodMigrationOperationEnd, cm.MigrationOperationEndRequest{Operation: operation}, &ended); err != nil {
		t.Fatalf("real AuthServer operation end: %v", err)
	}
	if ended.Fence == nil || ended.Fence.OperationToken != "" || ended.Operation != nil {
		t.Fatalf("real AuthServer end response=%+v", ended)
	}
}

func TestAuthRaftAutomaticFailoverMinorityGateAndRecovery(t *testing.T) {
	testAuthRaftAutomaticFailoverMinorityGateAndRecovery(t, false)
}

func TestAuthRaftStrictRestoreNewGroupFailoverAndFreshDisk(t *testing.T) {
	testAuthRaftAutomaticFailoverMinorityGateAndRecovery(t, true)
}

func testAuthRaftAutomaticFailoverMinorityGateAndRecovery(t *testing.T, disaster bool) {
	var endpoints []string
	for range 3 {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		endpoints = append(endpoints, "http://"+listener.Addr().String())
		listener.Close()
	}
	root := t.TempDir()
	directory := filepath.Join(root, "roles")
	var members []string
	for i, endpoint := range endpoints {
		members = append(members, fmt.Sprintf("auth-%d@%s@1@%d", i+1, endpoint, 100-i*10))
	}
	command := servercli.New(conf.GatewayOptions{})
	if err := command.Init("init", "--directory", directory, "--auth-raft-members", strings.Join(members, ",")); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	roles := directory
	var retiredAK string
	if disaster {
		sourceIdentity, err := cluster.LoadConfig(filepath.Join(directory, "auth-1.json"))
		if err != nil {
			t.Fatal(err)
		}
		before, err := clusterauth.NewServer(clusterauth.Config{Identity: sourceIdentity, StatePath: filepath.Join(root, "before.db")})
		if err != nil {
			t.Fatal(err)
		}
		key, err := before.CreateKey(context.Background(), clusterauth.KeyRequest{Principal: "before-recovery"})
		if err != nil {
			t.Fatal(err)
		}
		retiredAK = key.AccessKeyID
		var image bytes.Buffer
		if err = before.Snapshot(context.Background(), &image); err != nil {
			t.Fatal(err)
		}
		if err = before.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		sourceIdentity.AuthEpoch++
		sourceIdentity.Incarnation = "strict-recovered-generation"
		identityPath := filepath.Join(root, "new-signing-auth.json")
		if err = writeAuthHAJSON(identityPath, sourceIdentity); err != nil {
			t.Fatal(err)
		}
		roles = filepath.Join(root, "recovered-roles")
		rebuild := &Command{}
		if err = rebuild.Init("raft-init", "--cluster-config", identityPath, "--out-dir", roles); err != nil {
			t.Fatal(err)
		}
		if err = rebuild.Run(); err != nil {
			t.Fatal(err)
		}
		for i := range endpoints {
			identity, err := cluster.LoadConfig(filepath.Join(roles, fmt.Sprintf("auth-%d.json", i+1)))
			if err != nil || identity.Consensus.GroupID == sourceIdentity.Consensus.GroupID || identity.Consensus.Generation != sourceIdentity.Consensus.Generation+1 {
				t.Fatal("offline recovery reused old group generation", err)
			}
			if err = clusterauth.Restore(context.Background(), bytes.NewReader(image.Bytes()), filepath.Join(root, fmt.Sprintf("node-%d", i+1), "state.db"), identity); err != nil {
				t.Fatal(err)
			}
		}
	}
	var nodes []*authRaftTestNode
	for i, endpoint := range endpoints {
		path := filepath.Join(roles, fmt.Sprintf("auth-%d.json", i+1))
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		clusterruntime.ResolveBootstrap(&cfg, path)
		_, portText, _ := net.SplitHostPort(strings.TrimPrefix(endpoint, "http://"))
		var port int
		fmt.Sscan(portText, &port)
		node := &authRaftTestNode{config: cfg, url: endpoint, server: AuthServer{Identity: cfg, StatePath: filepath.Join(root, fmt.Sprintf("node-%d", i+1), "state.db"), Host: "127.0.0.1", Port: port}}
		nodes = append(nodes, node)
		startAuthRaftTestNode(t, node)
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			if node.cancel != nil {
				node.cancel()
			}
		}
		for _, node := range nodes {
			stopAuthRaftTestNode(t, node)
		}
	})
	leader := waitAuthRaftTestLeader(t, nodes)
	admin, err := cluster.LoadConfig(filepath.Join(directory, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	client := authRaftTestClient(t, endpoints[leader], nodes[leader].config, admin.AccessKeyID, admin.SecretAccessKey)
	if disaster {
		if _, err = client.RotateKey(context.Background(), retiredAK); err == nil {
			t.Fatal("new consensus group revived a permanently retired AK")
		}
	}
	policy, err := client.CreateNamespace(context.Background(), clusterauth.NamespacePolicy{Name: "durable", QuotaBytes: 9000})
	if err != nil {
		t.Fatal("quorum management commit", err)
	}
	key, err := client.CreateKey(context.Background(), clusterauth.KeyRequest{NamespaceID: policy.ID, Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	if err = client.DisableKey(context.Background(), key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	stopAuthRaftTestNode(t, nodes[leader])
	next := waitAuthRaftTestLeader(t, nodes)
	if next == leader {
		t.Fatal("stopped leader served requests")
	}
	newAdmin := authRaftTestClient(t, endpoints[next], nodes[next].config, admin.AccessKeyID, admin.SecretAccessKey)
	catalog, err := newAdmin.Catalog(context.Background())
	if err != nil || len(catalog) != 2 || catalog[1].ID != policy.ID || catalog[1].QuotaBytes != 9000 {
		t.Fatalf("new leader lost committed account state: %+v %v", catalog, err)
	}
	keys, err := newAdmin.ListKeys(context.Background(), policy.ID)
	if err != nil || len(keys) != 1 || !keys[0].Disabled {
		t.Fatal("automatic failover revived revoked credential", err)
	}
	meta, err := cluster.LoadConfig(filepath.Join(directory, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	user, err := cluster.LoadConfig(filepath.Join(directory, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	expectedSequence := uint64(4)
	if disaster {
		fresh, err := newAdmin.CreateKey(context.Background(), clusterauth.KeyRequest{Principal: "after-recovery"})
		if err != nil {
			t.Fatal(err)
		}
		user.AccessKeyID = fresh.AccessKeyID
		expectedSequence++
	}
	issuer := authRaftTestClient(t, endpoints[next], nodes[next].config, meta.ReplicaAccessKeyID, meta.ReplicaSecretAccessKey)
	grant := cluster.Grant{TargetNodeID: "data-1", StorageIncarnation: "disk", Operation: "read", VolumeID: "volume", PlanID: "plan", Objects: []cluster.ObjectScope{{ID: "object", Size: 6, Hash: strings.Repeat("0", 32)}}, Expires: time.Now().Add(time.Minute)}
	if _, err = issuer.Issue(context.Background(), user.AccessKeyID, grant); err != nil {
		t.Fatal("healthy majority could not issue the control grant", err)
	}
	other := 3 - leader - next
	stopAuthRaftTestNode(t, nodes[other])
	if _, err = newAdmin.Catalog(context.Background()); err == nil {
		t.Fatal("minority served an account read")
	}
	if _, err = newAdmin.CreateNamespace(context.Background(), clusterauth.NamespacePolicy{Name: "minority"}); err == nil {
		t.Fatal("minority acknowledged an account mutation")
	}
	if _, err = issuer.Lookup(user.AccessKeyID, ""); err == nil {
		t.Fatal("minority served an authenticated identity lookup")
	}
	if _, err = issuer.Issue(context.Background(), user.AccessKeyID, grant); err == nil {
		t.Fatal("minority issued a new ticket")
	}
	// Simulate complete loss of a stopped replica's owned state. Its consumed
	// initial voter image cannot be reused; quorum-certified recovery must join
	// the same group and replay the full seed plus all subsequent mutations.
	startAuthRaftTestNode(t, nodes[leader])
	waitAuthRaftTestLeader(t, nodes)
	if err = os.RemoveAll(filepath.Dir(nodes[other].server.StatePath)); err != nil {
		t.Fatal(err)
	}
	startAuthRaftTestNode(t, nodes[other])
	deadline := time.Now().Add(10 * time.Second)
	statusClient := &http.Client{Timeout: 300 * time.Millisecond}
	defer statusClient.CloseIdleConnections()
	for {
		var status cm.Status
		response, getErr := statusClient.Get(endpoints[other] + "/replicaz")
		if getErr == nil {
			getErr = json.NewDecoder(response.Body).Decode(&status)
			response.Body.Close()
		}
		if getErr == nil && status.Applied >= expectedSequence {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fresh disk never replayed the full account log: %+v %v", status, getErr)
		}
		time.Sleep(30 * time.Millisecond)
	}
	stopAuthRaftTestNode(t, nodes[other])
	rebuilt, err := clusterauth.NewServer(clusterauth.Config{Identity: nodes[other].config, StatePath: nodes[other].server.StatePath})
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close(context.Background())
	restored, err := rebuilt.ListKeys(context.Background(), policy.ID)
	if err != nil || len(restored) != 1 || !restored[0].Disabled {
		t.Fatal("fresh disk replay failed to retain namespace/revocation", err)
	}
	if disaster {
		defaults, err := rebuilt.ListKeys(context.Background(), "")
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, record := range defaults {
			if record.AccessKeyID == retiredAK {
				found = record.Retired && record.Disabled
			}
		}
		if !found {
			t.Fatal("fresh disk replay lost permanent disaster-recovery retirement")
		}
	}
}
