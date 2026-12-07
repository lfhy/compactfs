//go:build linux

package auth

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

const (
	authHashiCorpNetNSHelperEnv = "COMPACTFS_AUTH_HASHICORP_NETNS_HELPER"
	authHashiCorpNetNSSpecEnv   = "COMPACTFS_AUTH_HASHICORP_NETNS_SPEC"
	authHashiCorpNetNSBinaryEnv = "CPFS_AUTH_HASHICORP_NETNS_BINARY"
)

type authHashiCorpNetNSSpec struct {
	Config             cluster.Config `json:"config"`
	StatePath          string         `json:"state_path"`
	AuthorityDirectory string         `json:"authority_directory,omitempty"`
	Host               string         `json:"host"`
	Port               int            `json:"port"`
	Advertise          string         `json:"advertise"`
	NetworkNamespace   string         `json:"network_namespace"`
}

// TestAuthHashiCorpNetworkProcessHelper is the subprocess entry point for the
// opt-in netns gate below. AuthServer owns all service/Authority lifecycle; the
// parent only closes stdin to request a graceful context cancellation.
func TestAuthHashiCorpNetworkProcessHelper(t *testing.T) {
	if os.Getenv(authHashiCorpNetNSHelperEnv) != "1" {
		return
	}
	raw, err := os.ReadFile(os.Getenv(authHashiCorpNetNSSpecEnv))
	if err != nil {
		t.Fatal(err)
	}
	var spec authHashiCorpNetNSSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	if err := spec.Config.Validate(); err != nil {
		t.Fatalf("invalid helper config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- clusterruntime.RunWithHashiCorpTargetStopResponse(ctx, func(life context.Context, enqueue func(context.Context, cm.HashiCorpTargetStopRequest) error) error {
			return (&AuthServer{
				Identity:                      spec.Config,
				StatePath:                     spec.StatePath,
				AuthorityDirectory:            spec.AuthorityDirectory,
				Host:                          spec.Host,
				Port:                          spec.Port,
				Advertise:                     spec.Advertise,
				TargetStopAcceptedWithContext: enqueue,
			}).Run(life)
		})
	}()
	// Keep the helper alive until the parent closes its control pipe, while also
	// allowing an accepted target-stop callback to finish Run and terminate the
	// subprocess. Waiting on stdin unconditionally would mask the product
	// lifecycle cancellation and make an accepted RPC look like a hung target.
	controlDone := make(chan struct{})
	go func() {
		_, _ = bufio.NewReader(os.Stdin).ReadString('\x00')
		close(controlDone)
	}()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-controlDone:
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

// TestAuthHashiCorpNetworkIsolationNetNS runs three real AuthServer
// subprocesses in owned Linux network namespaces. It is opt-in because it
// needs root and iproute2. The test only changes its own bridge/veth devices;
// it never changes host firewall/routes or touches /data1.
func TestAuthHashiCorpNetworkIsolationNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_AUTH_HASHICORP_NETNS") != "1" {
		t.Skip("set COMPACTFS_AUTH_HASHICORP_NETNS=1 for the Auth product netns gate")
	}
	if os.Geteuid() != 0 {
		t.Skip("Auth product netns gate requires root")
	}
	ipPath, err := exec.LookPath("ip")
	if err != nil {
		t.Skipf("Auth product netns gate requires iproute2: %v", err)
	}
	workRoot := os.Getenv("CPFS_AUTH_HASHICORP_NETNS_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-auth-hashicorp-netns-")
	if err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_AUTH_HASHICORP_NETNS_KEEP") == "1"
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
			t.Logf("retained Auth product netns artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove Auth product netns artifacts: %v", err)
		}
	})

	httpPort := authHashiCorpNetNSFreePort(t)
	raftPort := authHashiCorpNetNSFreePort(t)
	addresses := make([]string, 3)
	raftAddresses := make([]string, 3)
	for i := range addresses {
		addresses[i] = netns.address(i, httpPort)
		raftAddresses[i] = netns.address(i, raftPort)
	}
	roles := filepath.Join(root, "roles")
	weightedMembers := make([]string, len(addresses))
	for i, address := range addresses {
		weightedMembers[i] = fmt.Sprintf("auth-%d@http://%s@1@100", i+1, address)
	}
	initialize := servercli.New(conf.GatewayOptions{})
	if err := initialize.Init("init", "--directory", roles, "--data-nodes", "3", "--meta-server", "http://"+netns.gatewayAddress()+":1", "--auth-raft-members", strings.Join(weightedMembers, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}

	tlsFixture := writeAuthHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"auth-1", "auth-2", "auth-3"})
	hashicorpMembers := make([]cluster.HashicorpConsensusMember, len(raftAddresses))
	for i, address := range raftAddresses {
		hashicorpMembers[i] = cluster.HashicorpConsensusMember{ID: fmt.Sprintf("auth-%d", i+1), Address: address}
	}
	pins := make(map[string]string, len(tlsFixture.pins))
	for id, pin := range tlsFixture.pins {
		pins[id] = pin
	}
	specs := make([]authHashiCorpNetNSSpec, len(addresses))
	for i := range addresses {
		cfg, err := cluster.LoadConfig(filepath.Join(roles, fmt.Sprintf("auth-%d.json", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		cfg.Consensus.Engine = "hashicorp-raft"
		cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{
			GroupID: cfg.Consensus.GroupID, Generation: cfg.Consensus.Generation,
			Bind: raftAddresses[i], Advertise: raftAddresses[i], Members: hashicorpMembers,
			CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i],
			PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: pins,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Auth HashiCorp config %d: %v", i, err)
		}
		specs[i] = authHashiCorpNetNSSpec{
			Config: cfg, StatePath: filepath.Join(root, fmt.Sprintf("state-%d.db", i+1)),
			Host: netns.ipAddress(i), Port: httpPort, Advertise: "http://" + addresses[i], NetworkNamespace: netns.namespaces[i],
		}
	}
	authorityManifest, target, authorityDirectories := prepareAuthHashiCorpNetNSAuthorityRoots(t, root, specs, pins)
	if authorityManifest.MigrationID == "" || target.TargetDigest == "" {
		t.Fatal("Auth HashiCorp migration fixture returned incomplete manifests")
	}
	for i := range specs {
		specs[i].AuthorityDirectory = authorityDirectories[specs[i].Config.ReplicaID]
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
	catalog, err := client.Catalog(ctx)
	if err != nil || len(catalog) != 1 {
		t.Fatalf("initial Auth catalog=%+v err=%v", catalog, err)
	}
	if _, err := client.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "netns-auth-initial"}); err != nil {
		t.Fatalf("initial Auth namespace commit: %v", err)
	}

	// One real veth fault leaves a two-node majority. The isolated process is
	// still alive, but its HTTP and Raft traffic are both unreachable.
	follower := (leader + 1) % len(active)
	netns.setBlocked(follower, true)
	if active[follower].exited() {
		t.Fatalf("isolated Auth follower exited: %v", active[follower].exitError())
	}
	waitAuthHashiCorpNetNSUnreachable(t, ctx, "http://"+addresses[follower])
	if active[follower].exited() {
		t.Fatalf("isolated Auth follower exited instead of remaining alive behind a down veth: %v", active[follower].exitError())
	}
	majorityClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := majorityClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "netns-auth-majority"}); err != nil {
		t.Fatalf("majority Auth commit while follower isolated: %v", err)
	}
	netns.setBlocked(follower, false)
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	replicatedCatalog, err := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey).Catalog(ctx)
	if err != nil || !authHashiCorpNetNSHasPolicy(replicatedCatalog, "netns-auth-majority") {
		t.Fatalf("majority Auth catalog after follower recovery=%+v err=%v", replicatedCatalog, err)
	}

	// Isolate both followers. The former leader must lose health/quorum and
	// cannot acknowledge a namespace mutation.
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	for i := range active {
		if i != leader {
			netns.setBlocked(i, true)
		}
	}
	if active[leader].exited() {
		t.Fatalf("Auth leader exited after both follower veths were isolated: %v", active[leader].exitError())
	}
	minorityBefore, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read Auth minority status before rejected mutation: %v", err)
	}
	waitAuthHashiCorpNetNSNotReady(t, ctx, "http://"+addresses[leader])
	minorityClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := minorityClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "netns-auth-no-majority"}); err == nil {
		t.Fatal("Auth minority acknowledged namespace mutation")
	}
	for i := range active {
		netns.setBlocked(i, false)
	}
	minorityAfter, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read Auth minority status after rejected mutation: %v", err)
	}
	assertAuthHashiCorpNetNSStatusUnchanged(t, minorityBefore, minorityAfter, "no-majority rejection")

	oldLeader := leader
	// Keep the former leader alive while its veth is isolated. The remaining
	// two HashiCorp voters must elect and commit without letting the stale
	// process turn a lost quorum into an acknowledged mutation.
	netns.setBlocked(oldLeader, true)
	if active[oldLeader].exited() {
		t.Fatalf("isolated Auth leader exited: %v", active[oldLeader].exitError())
	}
	leader = waitAuthHashiCorpNetNSLeaderExcept(t, ctx, addresses, active, oldLeader)
	replacementClient := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	if _, err := replacementClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "netns-auth-replacement"}); err != nil {
		t.Fatalf("replacement Auth leader commit: %v", err)
	}
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)
	expectedStatus, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[leader])
	if err != nil {
		t.Fatalf("read replacement Auth status: %v", err)
	}

	// Reconnect the still-live old process before catch-up. Its first
	// authenticated mutation must fail, and its durable sequence cannot pass
	// the replacement cut. This exercises the product Auth HTTP/Raft path.
	netns.setBlocked(oldLeader, false)
	if active[oldLeader].exited() {
		t.Fatalf("old Auth leader exited before stale probe: %v", active[oldLeader].exitError())
	}
	staleBefore, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[oldLeader])
	if err != nil {
		t.Fatalf("read stale Auth status before rejected mutation: %v", err)
	}
	if staleBefore.Last > expectedStatus.Last || staleBefore.Committed > expectedStatus.Committed || staleBefore.Applied > expectedStatus.Applied {
		t.Fatalf("stale Auth leader advanced beyond replacement cut before probe: stale=%+v replacement=%+v", staleBefore, expectedStatus)
	}
	staleCtx, stopStale := context.WithTimeout(ctx, 5*time.Second)
	staleClient := authRaftTestClient(t, "http://"+addresses[oldLeader], specs[oldLeader].Config, admin.AccessKeyID, admin.SecretAccessKey)
	_, staleWriteErr := staleClient.CreateNamespace(staleCtx, clusterauth.NamespacePolicy{Name: "netns-auth-live-stale"})
	stopStale()
	if staleWriteErr == nil {
		t.Fatal("reconnected stale Auth leader acknowledged a namespace mutation")
	}
	staleAfter, err := readAuthHashiCorpNetNSStatus(ctx, "http://"+addresses[oldLeader])
	if err != nil {
		t.Fatalf("read stale Auth status after rejected mutation: %v", err)
	}
	if staleAfter.Last > expectedStatus.Last || staleAfter.Committed > expectedStatus.Committed || staleAfter.Applied > expectedStatus.Applied {
		t.Fatalf("stale Auth leader advanced beyond replacement cut: stale=%+v replacement=%+v err=%v", staleAfter, expectedStatus, staleWriteErr)
	}
	t.Logf("live stale Auth write rejected: before=%+v after=%+v replacement=%+v err=%v", staleBefore, staleAfter, expectedStatus, staleWriteErr)
	waitAuthHashiCorpNetNSStatus(t, ctx, "http://"+addresses[oldLeader], expectedStatus)

	// Retain the existing process-level restart/readback check after the live
	// stale probe and catch-up have completed.
	active[oldLeader].kill(t)
	active[oldLeader] = start(oldLeader)
	waitAuthHashiCorpNetNSStatus(t, ctx, "http://"+addresses[oldLeader], expectedStatus)
	recoveredCatalog, err := authRaftTestClient(t, "http://"+addresses[leader], specs[leader].Config, admin.AccessKeyID, admin.SecretAccessKey).Catalog(ctx)
	if err != nil || !authHashiCorpNetNSHasPolicy(recoveredCatalog, "netns-auth-replacement") || !authHashiCorpNetNSHasPolicy(recoveredCatalog, "netns-auth-majority") {
		t.Fatalf("replacement Auth catalog=%+v err=%v", recoveredCatalog, err)
	}
	// Re-select a live leader after the stale probe and restart. A HashiCorp
	// follower can transiently report the recovered WAL while still being a
	// Candidate; target-stop RPC must be sent only after a fresh leader read.
	leader = waitAuthHashiCorpNetNSLeader(t, ctx, addresses, active)

	// Exercise the product route over the real namespace/veth transport after
	// the quorum and stale-writer checks. Accepted must cause the target Run to
	// return through its bounded lifecycle bridge; it is not a stop-completion
	// or inventory proof.
	targetIndex := leader
	target, intent, err := authHashiCorpNetNSTargetStopFixture(specs, targetIndex)
	if err != nil {
		t.Fatalf("build Auth target-stop fixture: %v", err)
	}
	intentDirectory := specs[targetIndex].AuthorityDirectory
	if err := cm.PublishHashiCorpTargetStopIntent(intentDirectory, intent); err != nil {
		t.Fatalf("publish Auth target-stop intent: %v", err)
	}
	intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatalf("hash Auth target-stop intent: %v", err)
	}
	callerID := specs[targetIndex].Config.Identities[admin.AccessKeyID].Principal
	request, err := cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(intentDirectory), intentSHA, specs[targetIndex].Config.ReplicaID, callerID)
	if err != nil {
		t.Fatalf("build Auth target-stop request: %v", err)
	}
	rpc := clusterruntime.HashiCorpTargetStopRPC{Endpoint: specs[targetIndex].Advertise + clusterauth.ControlPath, RPC: cluster.RPCClientConfig{
		ClusterID: specs[targetIndex].Config.ClusterID, NodeID: clusterauth.NodeID,
		AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20,
	}}
	if strings.TrimSpace(os.Getenv(authHashiCorpNetNSBinaryEnv)) != "" {
		completionDirectory := filepath.Join(root, "target-stop-completion")
		supervisor := clusterruntime.HashiCorpTargetStopSupervisor{
			Client: rpc, Request: request, CompletionDirectory: completionDirectory,
			CancelTarget: func(context.Context) error {
				return clusterruntime.ErrHashiCorpTargetStopAlreadyStopping
			},
			WaitTarget: func(context.Context) (int, error) {
				select {
				case <-active[targetIndex].done:
					if err := active[targetIndex].exitError(); err != nil && !errors.Is(err, context.Canceled) {
						return -1, err
					}
					return 0, nil
				case <-time.After(30 * time.Second):
					return -1, fmt.Errorf("Auth target %s did not return after accepted target-stop", specs[targetIndex].Config.ReplicaID)
				}
			},
			Now: func() time.Time { return time.Date(2026, 12, 6, 12, 5, 0, 0, time.UTC) },
		}
		completion, err := supervisor.Run(ctx)
		if err != nil {
			t.Fatalf("Auth target-stop supervisor: %v", err)
		}
		if completion.ExitStatus != 0 || completion.IntentPath != request.IntentPath || completion.StopIntentSHA256 != request.IntentSHA256 {
			t.Fatalf("Auth target-stop completion=%+v", completion)
		}
		if _, err := cm.LoadHashiCorpTargetStopCompletion(cm.HashiCorpTargetStopCompletionPath(completionDirectory)); err != nil {
			t.Fatalf("load Auth target-stop completion: %v", err)
		}
	} else {
		accepted, err := rpc.Request(ctx, request)
		if err != nil {
			t.Fatalf("authenticated Auth target-stop RPC: %v", err)
		}
		if err := cm.ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
			t.Fatalf("validate Auth target-stop acceptance: %v", err)
		}
		select {
		case <-active[targetIndex].done:
		case <-time.After(30 * time.Second):
			t.Fatalf("Auth target %s did not return after accepted target-stop", specs[targetIndex].Config.ReplicaID)
		}
		if err := active[targetIndex].exitError(); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("Auth target %s exited with error after accepted target-stop: %v", specs[targetIndex].Config.ReplicaID, err)
		}
	}
	if strings.TrimSpace(os.Getenv(authHashiCorpNetNSBinaryEnv)) != "" {
		if err := runAuthHashiCorpNetNSBatchInventory(t, root, target, specs, active, admin, ctx, request); err != nil {
			t.Fatalf("Auth target stop batch inventory: %v", err)
		}
	}
}

// TestAuthHashiCorpNetworkIsolationProductNetNS reuses the same quorum and
// target-stop assertions with the actual compactfs auth CLI. The helper gate
// above remains useful for focused AuthServer.Run diagnostics; this opt-in
// variant is the product-ELF evidence boundary.
func TestAuthHashiCorpNetworkIsolationProductNetNS(t *testing.T) {
	if os.Getenv("COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS") != "1" {
		t.Skip("set COMPACTFS_AUTH_HASHICORP_PRODUCT_NETNS=1 for the Auth CLI product netns gate")
	}
	if strings.TrimSpace(os.Getenv(authHashiCorpNetNSBinaryEnv)) == "" {
		t.Skipf("set %s to a built compactfs binary for the Auth CLI product netns gate", authHashiCorpNetNSBinaryEnv)
	}
	t.Setenv("COMPACTFS_AUTH_HASHICORP_NETNS", "1")
	TestAuthHashiCorpNetworkIsolationNetNS(t)
}

func authHashiCorpNetNSTargetStopFixture(specs []authHashiCorpNetNSSpec, targetIndex int) (cm.HashiCorpTargetManifest, cm.HashiCorpTargetStopIntent, error) {
	if targetIndex < 0 || targetIndex >= len(specs) || specs[targetIndex].AuthorityDirectory == "" {
		return cm.HashiCorpTargetManifest{}, cm.HashiCorpTargetStopIntent{}, fmt.Errorf("missing Authority directory for target index %d", targetIndex)
	}
	target, err := cm.LoadHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(specs[targetIndex].AuthorityDirectory))
	if err != nil {
		return cm.HashiCorpTargetManifest{}, cm.HashiCorpTargetStopIntent{}, fmt.Errorf("load staged HashiCorp target manifest: %w", err)
	}
	memberID := target.Members[0].NodeID
	for _, member := range target.Members {
		if member.NodeID == specs[targetIndex].Config.ReplicaID {
			memberID = member.NodeID
			break
		}
	}
	intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("a", 64), memberID, time.Date(2026, 12, 6, 12, 1, 0, 0, time.UTC))
	return target, intent, err
}

func runAuthHashiCorpNetNSBatchInventory(t *testing.T, root string, target cm.HashiCorpTargetManifest, specs []authHashiCorpNetNSSpec, active []*authHashiCorpNetNSProcess, admin cluster.Config, ctx context.Context, existingRequest cm.HashiCorpTargetStopRequest) error {
	t.Helper()
	byID := make(map[string]int, len(specs))
	for i, spec := range specs {
		byID[spec.Config.ReplicaID] = i
	}
	supervisors := make(map[string]clusterruntime.HashiCorpTargetStopSupervisor, len(target.Members))
	stateDirectories := make(map[string]string, len(target.Members))
	completionRoot := filepath.Join(root, "target-stop-batch-completions")
	for _, member := range target.Members {
		index, ok := byID[member.NodeID]
		if !ok {
			return fmt.Errorf("target member %s has no process spec", member.NodeID)
		}
		spec := specs[index]
		var request cm.HashiCorpTargetStopRequest
		if member.NodeID == existingRequest.MemberID {
			request = existingRequest
		} else {
			intent, err := cm.BuildHashiCorpTargetStopIntent(target, strings.Repeat("f", 32), strings.Repeat("a", 64), member.NodeID, time.Date(2026, 12, 6, 12, 6, 0, 0, time.UTC))
			if err != nil {
				return err
			}
			if err := cm.PublishHashiCorpTargetStopIntent(spec.AuthorityDirectory, intent); err != nil {
				return fmt.Errorf("publish intent for %s: %w", member.NodeID, err)
			}
			intentSHA, err := cm.HashiCorpTargetStopIntentSHA256(intent)
			if err != nil {
				return err
			}
			request, err = cm.NewHashiCorpTargetStopRequest(cm.HashiCorpTargetStopIntentPath(spec.AuthorityDirectory), intentSHA, member.NodeID, existingRequest.CallerID)
			if err != nil {
				return err
			}
		}
		completionDirectory := filepath.Join(completionRoot, member.NodeID)
		rpc := clusterruntime.HashiCorpTargetStopRPC{Endpoint: spec.Advertise + clusterauth.ControlPath, RPC: cluster.RPCClientConfig{
			ClusterID: spec.Config.ClusterID, NodeID: clusterauth.NodeID,
			AccessKeyID: admin.AccessKeyID, SecretAccessKey: admin.SecretAccessKey, MaxMessageBytes: 64 << 20,
		}}
		supervisors[member.NodeID] = clusterruntime.HashiCorpTargetStopSupervisor{
			Client: rpc, Request: request, CompletionDirectory: completionDirectory, RequireInventory: true,
			CancelTarget: func(context.Context) error { return clusterruntime.ErrHashiCorpTargetStopAlreadyStopping },
			WaitTarget: func(waitCtx context.Context) (int, error) {
				select {
				case <-active[index].done:
					if err := active[index].exitError(); err != nil && !errors.Is(err, context.Canceled) {
						return -1, err
					}
					return 0, nil
				case <-waitCtx.Done():
					return -1, waitCtx.Err()
				}
			},
			Now: func() time.Time { return time.Date(2026, 12, 6, 12, 7, 0, 0, time.UTC) },
		}
		stateDirectories[member.NodeID] = filepath.Join(spec.AuthorityDirectory, "hashicorp")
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
		return fmt.Errorf("got %d target completions, want %d", len(completions), len(target.Members))
	}
	wantInventory := completions[0].Completion.TargetStateInventorySHA256
	if wantInventory == "" {
		return errors.New("batch completion has empty inventory digest")
	}
	for _, completion := range completions[1:] {
		if completion.Completion.TargetStateInventorySHA256 != wantInventory {
			return fmt.Errorf("batch inventory digest differs for %s", completion.MemberID)
		}
	}
	t.Logf("Auth product target-stop batch inventory completed for %d members: digest=%s", len(completions), wantInventory)
	return nil
}

// prepareAuthHashiCorpNetNSAuthorityRoots exercises the same offline
// migration publication boundary as a production first-start rollout. The
// source is an empty, stable weighted Authority cut; the target roots carry
// only the canonical migration and per-member target manifests. HashiCorp
// creates its own fresh local state after opening each root. Publishing the
// target manifest alone would be rejected before election and would not prove
// a valid engine-open assembly.
func prepareAuthHashiCorpNetNSAuthorityRoots(t *testing.T, root string, specs []authHashiCorpNetNSSpec, pins map[string]string) (cm.AuthorityMigrationManifest, cm.HashiCorpTargetManifest, map[string]string) {
	t.Helper()
	if len(specs) == 0 {
		t.Fatal("Auth HashiCorp migration fixture requires members")
	}
	first := specs[0].Config
	if first.Consensus == nil || first.Consensus.Hashicorp == nil {
		t.Fatal("Auth HashiCorp migration fixture requires HashiCorp membership")
	}
	const nowString = "2026-12-06T12:00:00Z"
	now, err := time.Parse(time.RFC3339, nowString)
	if err != nil {
		t.Fatal(err)
	}
	sourceDirectory := filepath.Join(root, "authority-source")
	source, err := cm.Open(cm.Config{
		Directory: sourceDirectory, ClusterID: first.ClusterID, NodeID: first.ReplicaID,
		PeerNodeID: "raft:weighted-source", Incarnation: first.Incarnation, Epoch: first.AuthEpoch,
		Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1,
		Weighted: true,
	})
	if err != nil {
		t.Fatalf("open weighted migration source: %v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("close weighted migration source: %v", err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(sourceDirectory, cm.EngineHashiCorpRaft, now)
	if err != nil {
		t.Fatalf("plan HashiCorp migration source: %v", err)
	}
	members := make([]cm.HashiCorpTargetMember, 0, len(specs))
	for _, spec := range specs {
		h := spec.Config.Consensus.Hashicorp
		members = append(members, cm.HashiCorpTargetMember{
			NodeID: spec.Config.ReplicaID, Address: h.Advertise, PeerNodeID: "raft:" + spec.Config.ReplicaID,
			Incarnation: spec.Config.Incarnation, Epoch: spec.Config.AuthEpoch,
			CertificateFingerprint: pins[spec.Config.ReplicaID],
		})
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, first.ClusterID, first.Consensus.Hashicorp.GroupID, first.Consensus.Hashicorp.Generation, first.AuthEpoch, members, now)
	if err != nil {
		t.Fatalf("build HashiCorp target manifest: %v", err)
	}
	authorityDirectories := make(map[string]string, len(specs))
	for _, spec := range specs {
		authorityDirectories[spec.Config.ReplicaID] = filepath.Join(root, "authority", spec.Config.ReplicaID)
	}
	if err := cm.PrepareHashiCorpAuthorityRootSet(sourceDirectory, target, authorityDirectories, filepath.Join(root, "authority-quarantine")); err != nil {
		t.Fatalf("prepare HashiCorp Authority root set: %v", err)
	}
	return authorityManifest, target, authorityDirectories
}

type authHashiCorpNetNS struct {
	t          *testing.T
	ip         string
	bridge     string
	root       string
	namespaces []string
	interfaces []string
	guardian   *exec.Cmd
	closeOnce  sync.Once
}

func newAuthHashiCorpNetNS(t *testing.T, ipPath, workRoot string) *authHashiCorpNetNS {
	t.Helper()
	root, err := os.MkdirTemp(workRoot, "compactfs-auth-netns-root-")
	if err != nil {
		t.Fatal(err)
	}
	// PID-only names can collide with stale kernel objects after an interrupted
	// opt-in run. A short time token keeps repeated normal/race runs separate.
	token := fmt.Sprintf("%08x", uint32(time.Now().UnixNano())^uint32(os.Getpid()))
	h := &authHashiCorpNetNS{t: t, ip: ipPath, root: root, bridge: "cfahbr" + token}
	for i := 0; i < 3; i++ {
		h.namespaces = append(h.namespaces, fmt.Sprintf("cfahns%s%d", token, i))
		h.interfaces = append(h.interfaces, fmt.Sprintf("cfahe%s%d", token, i))
	}
	t.Cleanup(h.close)
	h.startGuardian()
	h.run("link", "add", "name", h.bridge, "type", "bridge")
	h.run("addr", "add", h.gatewayAddress()+"/24", "dev", h.bridge)
	h.run("link", "set", h.bridge, "up")
	for i, namespace := range h.namespaces {
		host := fmt.Sprintf("cfahv%s%d", token, i)
		peer := fmt.Sprintf("cfahp%s%d", token, i)
		h.run("netns", "add", namespace)
		h.run("link", "add", host, "type", "veth", "peer", "name", peer)
		h.run("link", "set", host, "master", h.bridge)
		h.run("link", "set", host, "up")
		h.run("link", "set", peer, "netns", namespace)
		h.run("netns", "exec", namespace, "ip", "link", "set", peer, "name", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", "lo", "up")
		h.run("netns", "exec", namespace, "ip", "addr", "add", h.ipAddress(i)+"/24", "dev", h.interfaces[i])
		h.run("netns", "exec", namespace, "ip", "link", "set", h.interfaces[i], "up")
	}
	return h
}

func (h *authHashiCorpNetNS) gatewayAddress() string { return "10.253.0.254" }

func (h *authHashiCorpNetNS) ipAddress(index int) string { return fmt.Sprintf("10.253.0.%d", index+1) }

func (h *authHashiCorpNetNS) address(index, port int) string {
	return net.JoinHostPort(h.ipAddress(index), strconv.Itoa(port))
}

func (h *authHashiCorpNetNS) run(args ...string) {
	h.t.Helper()
	command := exec.Command(h.ip, args...)
	if output, err := command.CombinedOutput(); err != nil {
		h.t.Fatalf("ip %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
}

func (h *authHashiCorpNetNS) setBlocked(index int, blocked bool) {
	state := "up"
	if blocked {
		state = "down"
	}
	h.run("netns", "exec", h.namespaces[index], "ip", "link", "set", h.interfaces[index], state)
}

func (h *authHashiCorpNetNS) startGuardian() {
	start, err := authHashiCorpNetNSProcStartTime(os.Getpid())
	if err != nil {
		h.t.Fatal(err)
	}
	const script = `parent="$1"; start="$2"; bridge="$3"; shift 3; while kill -0 "$parent" 2>/dev/null; do if [ -r "/proc/$parent/stat" ]; then current="$(awk '{print $22}' "/proc/$parent/stat" 2>/dev/null)"; if [ -n "$current" ] && [ "$current" != "$start" ]; then exit 0; fi; fi; sleep 1; done; for ns in "$@"; do ip netns del "$ns" 2>/dev/null || true; done; ip link del "$bridge" 2>/dev/null || true`
	args := []string{"-eu", "-c", script, "compactfs-auth-netns-guardian", strconv.Itoa(os.Getpid()), start, h.bridge}
	args = append(args, h.namespaces...)
	h.guardian = exec.Command("/bin/sh", args...)
	h.guardian.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := h.guardian.Start(); err != nil {
		h.t.Fatalf("start Auth netns guardian: %v", err)
	}
}

func (h *authHashiCorpNetNS) close() {
	h.closeOnce.Do(func() {
		if h.guardian != nil && h.guardian.Process != nil {
			_ = syscall.Kill(-h.guardian.Process.Pid, syscall.SIGTERM)
			_, _ = h.guardian.Process.Wait()
		}
		for i := len(h.namespaces) - 1; i >= 0; i-- {
			_ = exec.Command(h.ip, "netns", "del", h.namespaces[i]).Run()
		}
		_ = exec.Command(h.ip, "link", "del", h.bridge).Run()
		_ = os.RemoveAll(h.root)
	})
}

type authHashiCorpNetNSProcess struct {
	t        *testing.T
	spec     authHashiCorpNetNSSpec
	cmd      *exec.Cmd
	stdin    *os.File
	done     chan struct{}
	waitErr  error
	mu       sync.Mutex
	stopOnce sync.Once
}

func startAuthHashiCorpNetNSProcess(t *testing.T, root string, spec authHashiCorpNetNSSpec) *authHashiCorpNetNSProcess {
	t.Helper()
	specFile := filepath.Join(root, spec.Config.ReplicaID+"-process-spec.json")
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(specFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	logFile, err := os.OpenFile(filepath.Join(root, spec.Config.ReplicaID+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	ipPath, err := exec.LookPath("ip")
	if err != nil {
		t.Fatal(err)
	}
	binary := strings.TrimSpace(os.Getenv(authHashiCorpNetNSBinaryEnv))
	var args []string
	env := append(os.Environ(), "GOMAXPROCS=2")
	if binary == "" {
		args = []string{"netns", "exec", spec.NetworkNamespace, os.Args[0], "-test.run=^TestAuthHashiCorpNetworkProcessHelper$", "-test.count=1", "-test.timeout=180s"}
		env = append(env, authHashiCorpNetNSHelperEnv+"=1", authHashiCorpNetNSSpecEnv+"="+specFile)
	} else {
		binary, err = filepath.Abs(binary)
		if err != nil {
			t.Fatal(err)
		}
		if info, statErr := os.Stat(binary); statErr != nil || !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
			if statErr == nil {
				statErr = errors.New("binary is not an executable regular file")
			}
			t.Fatalf("Auth product binary %q: %v", binary, statErr)
		}
		emptyConfig := filepath.Join(root, "auth-product-empty.toml")
		if _, statErr := os.Stat(emptyConfig); errors.Is(statErr, os.ErrNotExist) {
			if writeErr := os.WriteFile(emptyConfig, nil, 0o600); writeErr != nil {
				t.Fatal(writeErr)
			}
		} else if statErr != nil {
			t.Fatal(statErr)
		}
		configPath := filepath.Join(root, spec.Config.ReplicaID+"-product-cluster.json")
		configRaw, marshalErr := json.Marshal(spec.Config)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if writeErr := os.WriteFile(configPath, configRaw, 0o600); writeErr != nil {
			t.Fatal(writeErr)
		}
		args = []string{"netns", "exec", spec.NetworkNamespace, binary, "auth", "-c", emptyConfig,
			"--cluster-config", configPath, "--state", spec.StatePath, "--host", spec.Host,
			"--port", strconv.Itoa(spec.Port), "--advertise", spec.Advertise}
		if spec.AuthorityDirectory != "" {
			args = append(args, "--authority-directory", spec.AuthorityDirectory)
		}
		env = append(env, "CGO_ENABLED=0", "GOWORK=off")
	}
	cmd := exec.Command(ipPath, args...)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = logFile, logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = logFile.Close()
		t.Fatal(err)
	}
	process := &authHashiCorpNetNSProcess{t: t, spec: spec, cmd: cmd, done: make(chan struct{})}
	process.stdin = stdin.(*os.File)
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		t.Fatalf("start Auth %s: %v", spec.Config.ReplicaID, err)
	}
	go func() {
		process.mu.Lock()
		process.waitErr = cmd.Wait()
		process.mu.Unlock()
		_ = logFile.Close()
		close(process.done)
	}()
	return process
}

func (p *authHashiCorpNetNSProcess) exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *authHashiCorpNetNSProcess) exitError() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waitErr
}

func (p *authHashiCorpNetNSProcess) stop(t *testing.T) {
	t.Helper()
	p.stopOnce.Do(func() {
		if p.stdin != nil {
			_ = p.stdin.Close()
		}
		if p.cmd != nil && p.cmd.Process != nil {
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM)
		}
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			if p.cmd != nil && p.cmd.Process != nil {
				_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
			}
			select {
			case <-p.done:
			case <-time.After(5 * time.Second):
				t.Errorf("Auth process %s did not stop", p.spec.Config.ReplicaID)
			}
		}
	})
}

func (p *authHashiCorpNetNSProcess) kill(t *testing.T) {
	t.Helper()
	p.stopOnce.Do(func() {
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		}
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			t.Errorf("Auth process %s did not die", p.spec.Config.ReplicaID)
		}
	})
}

func authHashiCorpNetNSProcStartTime(pid int) (string, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(raw))
	if len(fields) < 22 {
		return "", fmt.Errorf("/proc/%d/stat has too few fields", pid)
	}
	return fields[21], nil
}

func authHashiCorpNetNSFreePort(t *testing.T) int {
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

func waitAuthHashiCorpNetNSLeader(t *testing.T, ctx context.Context, addresses []string, processes []*authHashiCorpNetNSProcess) int {
	return waitAuthHashiCorpNetNSLeaderExcept(t, ctx, addresses, processes, -1)
}

func waitAuthHashiCorpNetNSLeaderExcept(t *testing.T, ctx context.Context, addresses []string, processes []*authHashiCorpNetNSProcess, excluded int) int {
	t.Helper()
	client := &http.Client{Timeout: 300 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.NewTimer(45 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		for i, process := range processes {
			if i != excluded && process != nil && process.exited() {
				t.Fatalf("Auth HashiCorp member %d exited while waiting for leader: %v", i, process.exitError())
			}
		}
		// Read the excluded member too when its endpoint is reachable. It must
		// participate in the split-brain census; `excluded` only prevents it
		// from being selected as the replacement return value.
		census := collectAuthHashiCorpNetNSLeaderCensus(ctx, addresses, processes, -1)
		if len(census.leaders) > 1 {
			t.Fatalf("multiple active Auth HashiCorp leaders: statuses=%+v", census.statuses)
		}
		if len(census.leaders) == 1 && census.leaders[0] != excluded && authHashiCorpNetNSLeaderCensusConsistent(census, true) {
			i := census.leaders[0]
			response, err := client.Get("http://" + addresses[i] + "/healthz")
			if err == nil {
				_ = response.Body.Close()
				if response.StatusCode == http.StatusOK {
					logAuthHashiCorpNetNSLeaderCensus(t, census)
					return i
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("Auth HashiCorp leader wait canceled: %v", ctx.Err())
		case <-deadline.C:
			t.Fatal("Auth HashiCorp quorum failed to activate a leader")
		case <-ticker.C:
		}
	}
}

func waitAuthHashiCorpNetNSUnreachable(t *testing.T, ctx context.Context, endpoint string) {
	t.Helper()
	client := &http.Client{Timeout: 150 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		requestCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		request, _ := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint+"/healthz", nil)
		response, err := client.Do(request)
		cancel()
		if response != nil {
			_ = response.Body.Close()
		}
		if err != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("isolated Auth endpoint remained reachable: %s", endpoint)
}

func waitAuthHashiCorpNetNSNotReady(t *testing.T, ctx context.Context, endpoint string) {
	t.Helper()
	client := &http.Client{Timeout: 300 * time.Millisecond}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		requestCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		request, _ := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint+"/healthz", nil)
		response, err := client.Do(request)
		cancel()
		if response != nil {
			status := response.StatusCode
			_ = response.Body.Close()
			if status != http.StatusOK {
				return
			}
		}
		if err != nil {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("Auth minority remained ready without a quorum: %s", endpoint)
}

func authHashiCorpNetNSHasPolicy(catalog []clusterauth.NamespacePolicy, name string) bool {
	for _, policy := range catalog {
		if policy.Name == name {
			return true
		}
	}
	return false
}

type authHashiCorpNetNSStatus struct {
	Last      uint64  `json:"last"`
	Committed uint64  `json:"committed"`
	Applied   uint64  `json:"applied"`
	HeadHash  string  `json:"head_hash"`
	NodeID    string  `json:"node_id"`
	Role      cm.Role `json:"role"`
	Ready     bool    `json:"ready"`
	Active    bool    `json:"active"`
	Term      uint64  `json:"term"`
	LeaderID  string  `json:"leader_id"`
}

type authHashiCorpNetNSLeaderCensus struct {
	statuses    map[int]authHashiCorpNetNSStatus
	unreachable map[int]string
	unready     map[int]string
	leaders     []int
}

func collectAuthHashiCorpNetNSLeaderCensus(ctx context.Context, addresses []string, processes []*authHashiCorpNetNSProcess, excluded int) authHashiCorpNetNSLeaderCensus {
	census := authHashiCorpNetNSLeaderCensus{
		statuses:    make(map[int]authHashiCorpNetNSStatus, len(addresses)),
		unreachable: make(map[int]string),
		unready:     make(map[int]string),
	}
	for i, endpoint := range addresses {
		if i == excluded {
			census.unreachable[i] = "excluded by replacement wait"
			continue
		}
		if i >= len(processes) || processes[i] == nil {
			census.unreachable[i] = "process unavailable"
			continue
		}
		status, reachable, err := readAuthHashiCorpNetNSCensusStatus(ctx, "http://"+endpoint)
		if !reachable {
			census.unreachable[i] = err.Error()
			continue
		}
		census.statuses[i] = status
		if err != nil {
			census.unready[i] = err.Error()
		}
		if status.Active && status.Ready && status.Role == cm.Leader {
			census.leaders = append(census.leaders, i)
		}
	}
	return census
}

func authHashiCorpNetNSLeaderCensusConsistent(census authHashiCorpNetNSLeaderCensus, requireLeader bool) bool {
	if len(census.leaders) == 0 {
		return !requireLeader
	}
	if len(census.leaders) != 1 {
		return false
	}
	leader := census.statuses[census.leaders[0]]
	if leader.LeaderID == "" || leader.LeaderID != leader.NodeID || leader.Term == 0 {
		return false
	}
	for _, status := range census.statuses {
		if status.LeaderID != leader.LeaderID || status.Term != leader.Term {
			return false
		}
	}
	return true
}

func logAuthHashiCorpNetNSLeaderCensus(t *testing.T, census authHashiCorpNetNSLeaderCensus) {
	t.Helper()
	indexes := make([]int, 0, len(census.statuses))
	for index := range census.statuses {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	t.Logf("Auth leader census reachable=%v unreachable=%v unready=%v active_ready_leaders=%v", indexes, census.unreachable, census.unready, census.leaders)
}

func readAuthHashiCorpNetNSCensusStatus(ctx context.Context, endpoint string) (authHashiCorpNetNSStatus, bool, error) {
	requestCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint+"/replicaz", nil)
	if err != nil {
		return authHashiCorpNetNSStatus{}, false, err
	}
	response, err := (&http.Client{Timeout: 700 * time.Millisecond}).Do(request)
	if err != nil {
		return authHashiCorpNetNSStatus{}, false, err
	}
	defer response.Body.Close()
	var status authHashiCorpNetNSStatus
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		return authHashiCorpNetNSStatus{}, true, err
	}
	if response.StatusCode != http.StatusOK {
		return status, true, fmt.Errorf("status endpoint returned %s", response.Status)
	}
	return status, true, nil
}

func readAuthHashiCorpNetNSStatus(ctx context.Context, endpoint string) (authHashiCorpNetNSStatus, error) {
	requestCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(requestCtx, http.MethodGet, endpoint+"/replicaz", nil)
	if err != nil {
		return authHashiCorpNetNSStatus{}, err
	}
	response, err := (&http.Client{Timeout: 700 * time.Millisecond}).Do(request)
	if err != nil {
		return authHashiCorpNetNSStatus{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return authHashiCorpNetNSStatus{}, fmt.Errorf("status endpoint returned %s", response.Status)
	}
	var status authHashiCorpNetNSStatus
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		return authHashiCorpNetNSStatus{}, err
	}
	return status, nil
}

func assertAuthHashiCorpNetNSStatusUnchanged(t *testing.T, before, after authHashiCorpNetNSStatus, phase string) {
	t.Helper()
	if before.Last != after.Last || before.Committed != after.Committed || before.Applied != after.Applied || before.HeadHash != after.HeadHash {
		t.Fatalf("Auth status advanced during %s: before=%+v after=%+v", phase, before, after)
	}
}

func waitAuthHashiCorpNetNSStatus(t *testing.T, ctx context.Context, endpoint string, expected authHashiCorpNetNSStatus) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		status, err := readAuthHashiCorpNetNSStatus(ctx, endpoint)
		if err == nil && status.Last >= expected.Last && status.Committed >= expected.Committed && status.Applied >= expected.Applied && status.HeadHash == expected.HeadHash {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	status, err := readAuthHashiCorpNetNSStatus(ctx, endpoint)
	t.Fatalf("restarted Auth status did not catch up: got=%+v want>=%+v err=%v", status, expected, err)
}
