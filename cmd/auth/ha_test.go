package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

func TestAuthPairedCommitRecoveryAndFencedPromotion(t *testing.T) {
	testAuthPairedCommitRecoveryAndFencedPromotion(t, false)
}

func TestAuthPairedDisasterRestoreAndFreshFollowerCheckpoint(t *testing.T) {
	testAuthPairedCommitRecoveryAndFencedPromotion(t, true)
}

func testAuthPairedCommitRecoveryAndFencedPromotion(t *testing.T, disaster bool) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	initialize := servercli.New(conf.GatewayOptions{})
	if err := initialize.Init("init", "--directory", credentials, "--compute-nodes", "0"); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	addresses := [2]string{backupFreeAddress(t), backupFreeAddress(t)}
	urls := [2]string{"http://" + addresses[0], "http://" + addresses[1]}
	// This suite explicitly exercises the two-replica protocol. Initialization
	// now creates Raft by default; construct the paired identity in the fixture.
	identity.Consensus = nil
	identity.ReplicaID, identity.ReplicaAccessKeyID, identity.ReplicaSecretAccessKey = "", "", ""
	roles, err := addAuthReplicaIdentities(&identity, urls[0], urls[1])
	if err != nil {
		t.Fatal(err)
	}
	gatewayHTTP := httptest.NewUnstartedServer(nil)
	gateway, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + gatewayHTTP.Listener.Addr().String(), ClusterID: identity.ClusterID})
	if err != nil {
		gatewayHTTP.Listener.Close()
		t.Fatal(err)
	}
	gatewayHTTP.Config.Handler = gateway
	gatewayHTTP.Start()
	t.Cleanup(func() { _ = gateway.Close(); gatewayHTTP.Close() })
	identityPath := filepath.Join(root, "auth.json")
	if err := writeAuthHAJSON(identityPath, identity); err != nil {
		t.Fatal(err)
	}
	rolePaths := [2]string{filepath.Join(root, "auth-a-ha.json"), filepath.Join(root, "auth-b-ha.json")}
	for i, path := range rolePaths {
		if err := writeAuthHAJSON(path, roles[filepath.Base(path)]); err != nil {
			t.Fatal(i, err)
		}
	}
	states := [2]string{filepath.Join(root, "a.db"), filepath.Join(root, "b.db")}
	var retiredAK string
	wantCatalog := 2
	if disaster {
		before, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "before-disaster.db")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = before.CreateNamespace(context.Background(), clusterauth.NamespacePolicy{Name: "seeded-before-disaster", QuotaBytes: 777}); err != nil {
			t.Fatal(err)
		}
		user, err := cluster.LoadConfig(filepath.Join(credentials, "client.json"))
		if err != nil {
			t.Fatal(err)
		}
		retiredAK = user.AccessKeyID
		var image bytes.Buffer
		if err = before.Snapshot(context.Background(), &image); err != nil {
			t.Fatal(err)
		}
		if err = before.DisableKey(context.Background(), retiredAK); err != nil {
			t.Fatal(err)
		}
		if err = before.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
		identity.AuthEpoch++
		identity.Incarnation = "strict-recovery-signing-generation"
		if err = writeAuthHAJSON(identityPath, identity); err != nil {
			t.Fatal(err)
		}
		for _, state := range states {
			if err = clusterauth.Restore(context.Background(), bytes.NewReader(image.Bytes()), state, identity); err != nil {
				t.Fatal(err)
			}
		}
		wantCatalog++
	}
	var stop [2]func()
	start := func(i int, cfg cluster.Config, rolePath, state string) {
		t.Helper()
		port, err := strconv.Atoi(strings.Split(addresses[i], ":")[1])
		if err != nil {
			t.Fatal(err)
		}
		command := &Command{host: "127.0.0.1", port: port, gatewayOptions: conf.GatewayOptions{Gateway: gatewayHTTP.URL}}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- command.runPairedAuth(ctx, cfg, state, &authHAOptions{config: rolePath}) }()
		stopped := false
		stop[i] = func() {
			if stopped {
				return
			}
			stopped = true
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("stop Auth %d: %v", i, err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("Auth %d did not stop", i)
			}
		}
		t.Cleanup(stop[i])
	}
	start(1, identity, rolePaths[1], states[1])
	start(0, identity, rolePaths[0], states[0])
	backupWaitReady(t, urls[0])
	admin, err := cluster.LoadConfig(filepath.Join(credentials, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	rpc := func(base string) *cluster.RPCClient {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		config := admin.RPCConfig()
		config.NodeID = clusterauth.NodeID
		client, err := cluster.DialRPC(ctx, base+clusterauth.ControlPath, config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	leader := rpc(urls[0])
	var created clusterauth.NamespacePolicy
	if err := leader.Call(ctx, "namespace.create", clusterauth.NamespacePolicy{Name: "shared"}, &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" || created.Revision != 1 {
		t.Fatal(created)
	}
	follower := rpc(urls[1])
	var catalog []clusterauth.NamespacePolicy
	if err := follower.Call(ctx, "catalog.list", struct{}{}, &catalog); err == nil {
		t.Fatal("follower served management/catalog before activation")
	}
	stop[1]()
	if err := leader.Call(ctx, "namespace.create", clusterauth.NamespacePolicy{Name: "unconfirmed"}, &clusterauth.NamespacePolicy{}); err == nil {
		t.Fatal("Auth management write acknowledged without standby")
	}
	if err := leader.Call(ctx, "catalog.list", struct{}{}, &catalog); err == nil {
		t.Fatal("indeterminate Auth stayed active")
	}
	stop[0]()
	start(1, identity, rolePaths[1], states[1])
	start(0, identity, rolePaths[0], states[0])
	backupWaitReady(t, urls[0])
	leader = rpc(urls[0])
	if err := leader.Call(ctx, "catalog.list", struct{}{}, &catalog); err != nil {
		t.Fatal(err)
	}
	if len(catalog) != wantCatalog {
		t.Fatalf("recovered catalog includes uncommitted write: %+v", catalog)
	}
	stop[0]()
	stop[1]()
	// Run the actual stopped-runtime promotion and a real external fence
	// executable. An exit code is trusted only as the configured fencer contract.
	fence := filepath.Join(root, "fence-auth")
	marker := filepath.Join(root, "fenced")
	if err := os.WriteFile(fence, []byte("#!/bin/sh\nprintf fenced >> \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	argv, _ := json.Marshal([]string{fence, marker})
	replacementDirectory := filepath.Join(root, "replacement")
	promotion := &authPromotionCommand{config: identityPath, state: states[1], haConfig: rolePaths[1], fence: string(argv), replacementConfig: rolePaths[0], replacementDirectory: replacementDirectory, peer: urls[0], promotedServer: urls[1]}
	if disaster {
		// A failed output phase must keep leadership closed, retain the caller's
		// existing pathname and resume the same fence proof without a second fence.
		if err := os.WriteFile(replacementDirectory, []byte("owned"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := promotion.run(ctx); err == nil {
			t.Fatal("promotion overwrote an existing replacement target")
		}
		file, err := os.Open(states[1] + ".authority/authority.db")
		if err != nil {
			t.Fatal(err)
		}
		state, inspectErr := cm.InspectRecord(file)
		if err = errors.Join(inspectErr, file.Close()); err != nil || state.Active || state.Ready || state.Role != cm.Leader {
			t.Fatalf("output failure opened admission: %+v %v", state, err)
		}
		body, _ := os.ReadFile(replacementDirectory)
		if string(body) != "owned" {
			t.Fatal("existing output changed")
		}
		if err := os.Remove(replacementDirectory); err != nil {
			t.Fatal(err)
		}
	}
	if err := promotion.run(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("external fence not executed", err)
	}
	promoted, err := loadAuthHAConfig(rolePaths[1], identity)
	if err != nil {
		t.Fatal(err)
	}
	if promoted.Epoch != 2 || !disaster && identity.AuthEpoch != 1 || disaster && identity.AuthEpoch != 2 {
		t.Fatalf("leadership/signing generations conflated: %+v", promoted)
	}
	// Re-running after publication resumes the same durable fence decision.
	if err := promotion.run(ctx); err != nil {
		t.Fatal("resume promotion", err)
	}
	if fenced, _ := os.ReadFile(marker); string(fenced) != "fenced" {
		t.Fatal("output retry repeated the external fence", string(fenced))
	}
	replacementIdentity, err := cluster.LoadConfig(filepath.Join(replacementDirectory, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	start(0, replacementIdentity, filepath.Join(replacementDirectory, "ha.json"), filepath.Join(replacementDirectory, "state.db"))
	start(1, identity, rolePaths[1], states[1])
	backupWaitReady(t, urls[1])
	deadline := time.Now().Add(5 * time.Second)
	for {
		registered := false
		for _, service := range gateway.State().Services {
			if service.ID == "auth-b" && service.Epoch == 2 && service.Role == "leader" {
				registered = true
			}
		}
		if registered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("promoted Auth did not advertise physical leadership epoch")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The old auth-a lease still points at a follower. Its lower independent
	// leadership epoch must not win routing over auth-b's new registration.
	leader = rpc(gatewayHTTP.URL)
	catalog = nil
	if err := leader.Call(ctx, "catalog.list", struct{}{}, &catalog); err != nil {
		t.Fatal(err)
	}
	shared := false
	for _, policy := range catalog {
		shared = shared || policy.Name == "shared" && policy.ID == created.ID
	}
	if len(catalog) != wantCatalog || !shared {
		t.Fatalf("replacement WAL lost namespace: %+v", catalog)
	}
	var key clusterauth.CreatedCredential
	if err := leader.Call(ctx, "key.create", clusterauth.KeyRequest{NamespaceID: created.ID, Principal: "account"}, &key); err != nil {
		t.Fatal(err)
	}
	if key.AccessKeyID == "" || key.SecretAccessKey == "" {
		t.Fatal("new HA leader failed to persist key")
	}
	if disaster {
		meta, err := cluster.LoadConfig(filepath.Join(credentials, "meta.json"))
		if err != nil {
			t.Fatal(err)
		}
		client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: gatewayHTTP.URL, Epoch: identity.AuthEpoch, Incarnation: identity.Incarnation, RPC: cluster.RPCClientConfig{ClusterID: identity.ClusterID, AccessKeyID: meta.ReplicaAccessKeyID, SecretAccessKey: meta.ReplicaSecretAccessKey}})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if _, err = client.Lookup(retiredAK, ""); err == nil {
			t.Fatal("fresh standby rebuilt the retired seed from old JSON")
		}
		var retired []clusterauth.CredentialInfo
		if err = leader.Call(ctx, "key.list", map[string]string{"id": ""}, &retired); err != nil {
			t.Fatal(err)
		}
		found := false
		for _, record := range retired {
			found = found || record.AccessKeyID == retiredAK && record.Retired && record.Disabled
		}
		if !found {
			t.Fatal("replacement lost the permanent retired audit")
		}
		if _, err = client.Lookup(key.AccessKeyID, ""); err != nil {
			t.Fatal("new AK unavailable after full checkpoint recovery", err)
		}
		grant := cluster.Grant{TargetNodeID: "data-1", StorageIncarnation: "disk", Operation: "read", NamespaceID: created.ID, VolumeID: "recovered-volume", PlanID: "plan", Objects: []cluster.ObjectScope{{ID: "object", Size: 6, Hash: strings.Repeat("0", 32)}}, Expires: time.Now().Add(time.Minute)}
		if _, err = client.Issue(ctx, key.AccessKeyID, grant); err != nil {
			t.Fatal("fresh AK cannot issue after replacement", err)
		}
		feed, err := client.Revocations(ctx, 0)
		if err != nil || len(feed) < 2 {
			t.Fatalf("retirement revocation feed missing %+v %v", feed, err)
		}
	}
}

func TestAuthPairedRejectsDifferentBootstrapAtEqualWAL(t *testing.T) {
	root := t.TempDir()
	credentials := initializedCluster(t)
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	identity.Consensus = nil
	identity.ReplicaID, identity.ReplicaAccessKeyID, identity.ReplicaSecretAccessKey = "", "", ""
	addresses := [2]string{backupFreeAddress(t), backupFreeAddress(t)}
	roles, err := addAuthReplicaIdentities(&identity, "http://"+addresses[0], "http://"+addresses[1])
	if err != nil {
		t.Fatal(err)
	}
	different := identity
	different.Identities = make(map[string]cluster.Identity, len(identity.Identities))
	changed := false
	for key, value := range identity.Identities {
		if !changed && clusterruntime.IdentityHasRole(value, "client") {
			value.SecretAccessKey = strings.Repeat("d", 32)
			changed = true
		}
		different.Identities[key] = value
	}
	if !changed {
		t.Fatal("fixture has no client identity")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	followerDone := make(chan error, 1)
	for i := 0; i < 2; i++ {
		if err := writeAuthHAJSON(filepath.Join(root, fmt.Sprintf("auth-%c-ha.json", 'a'+i)), roles[fmt.Sprintf("auth-%c-ha.json", 'a'+i)]); err != nil {
			t.Fatal(err)
		}
	}
	port := func(i int) int {
		value, err := strconv.Atoi(strings.Split(addresses[i], ":")[1])
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	follower := &Command{host: "127.0.0.1", port: port(1)}
	go func() {
		followerDone <- follower.runPairedAuth(ctx, different, filepath.Join(root, "b.db"), &authHAOptions{config: filepath.Join(root, "auth-b-ha.json")})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-followerDone:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(10 * time.Second):
			t.Error("follower did not close")
		}
	})
	leader := &Command{host: "127.0.0.1", port: port(0)}
	done := make(chan error, 1)
	go func() {
		done <- leader.runPairedAuth(ctx, identity, filepath.Join(root, "a.db"), &authHAOptions{config: filepath.Join(root, "auth-a-ha.json")})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, cm.ErrDiverged) {
			t.Fatalf("different seed did not fail closed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("different seed activated or hung despite identical empty WAL")
	}
}
