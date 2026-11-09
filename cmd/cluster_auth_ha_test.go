package cmd

import (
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

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/clustergateway"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
)

func TestAuthPairedCommitRecoveryAndFencedPromotion(t *testing.T) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	initialize := &serverCommand{}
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
	var stop [2]func()
	start := func(i int, cfg cluster.Config, rolePath, state string) {
		t.Helper()
		port, err := strconv.Atoi(strings.Split(addresses[i], ":")[1])
		if err != nil {
			t.Fatal(err)
		}
		command := &authCommand{host: "127.0.0.1", port: port, gatewayOptions: GlobalGatewayOptions{Gateway: gatewayHTTP.URL}}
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
	if len(catalog) != 2 {
		t.Fatalf("recovered catalog includes uncommitted write: %+v", catalog)
	}
	stop[0]()
	stop[1]()
	// Run the actual stopped-runtime promotion and a real external fence
	// executable. An exit code is trusted only as the configured fencer contract.
	fence := filepath.Join(root, "fence-auth")
	marker := filepath.Join(root, "fenced")
	if err := os.WriteFile(fence, []byte("#!/bin/sh\nprintf fenced > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	argv, _ := json.Marshal([]string{fence, marker})
	replacementDirectory := filepath.Join(root, "replacement")
	promotion := &authPromotionCommand{config: identityPath, state: states[1], haConfig: rolePaths[1], fence: string(argv), replacementConfig: rolePaths[0], replacementDirectory: replacementDirectory, peer: urls[0], promotedServer: urls[1]}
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
	if promoted.Epoch != 2 || identity.AuthEpoch != 1 {
		t.Fatalf("leadership/signing generations conflated: %+v", promoted)
	}
	// Re-running after publication resumes the same durable fence decision.
	if err := promotion.run(ctx); err != nil {
		t.Fatal("resume promotion", err)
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
	if len(catalog) != 2 || catalog[1].ID != created.ID {
		t.Fatalf("replacement WAL lost namespace: %+v", catalog)
	}
	var key clusterauth.CreatedCredential
	if err := leader.Call(ctx, "key.create", clusterauth.KeyRequest{NamespaceID: created.ID, Principal: "account"}, &key); err != nil {
		t.Fatal(err)
	}
	if key.AccessKeyID == "" || key.SecretAccessKey == "" {
		t.Fatal("new HA leader failed to persist key")
	}
}

func TestAuthPairedRejectsDifferentBootstrapAtEqualWAL(t *testing.T) {
	root := t.TempDir()
	credentials := initializedCluster(t)
	identity, err := cluster.LoadConfig(filepath.Join(credentials, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	addresses := [2]string{backupFreeAddress(t), backupFreeAddress(t)}
	roles, err := addAuthReplicaIdentities(&identity, "http://"+addresses[0], "http://"+addresses[1])
	if err != nil {
		t.Fatal(err)
	}
	different := identity
	different.Identities = make(map[string]cluster.Identity, len(identity.Identities))
	changed := false
	for key, value := range identity.Identities {
		if !changed && identityHasRole(value, "client") {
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
	follower := &authCommand{host: "127.0.0.1", port: port(1)}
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
	leader := &authCommand{host: "127.0.0.1", port: port(0)}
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
