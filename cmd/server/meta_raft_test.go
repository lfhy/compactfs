package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	authcli "github.com/lfhy/compactfs/cmd/auth"
	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

func TestMetaRaftFilesFailoverAndNativeRebuild(t *testing.T) {
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	gwHTTP := httptest.NewUnstartedServer(nil)
	gwURL := "http://" + gwHTTP.Listener.Addr().String()
	addresses := []string{backupFreeAddress(t), backupFreeAddress(t), backupFreeAddress(t)}
	var specs []string
	for i, address := range addresses {
		specs = append(specs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", roles, "--compute-nodes", "0", "--data-nodes", "4", "--meta-server", gwURL, "--meta-raft-members", strings.Join(specs, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(roles, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	gw, err := clustergateway.New(clustergateway.Config{Advertise: gwURL, ClusterID: load("meta-1").ClusterID, Lease: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	gwHTTP.Config.Handler = gw
	gwHTTP.Start()
	t.Cleanup(func() { _ = gw.Close(); gwHTTP.Close() })
	authAddress := backupFreeAddress(t)
	authCfg := load("auth")
	clusterruntime.ResolveBootstrap(&authCfg, filepath.Join(roles, "auth.json"))
	authPort, err := strconv.Atoi(strings.Split(authAddress, ":")[1])
	if err != nil {
		t.Fatal(err)
	}
	authService := &authcli.AuthServer{Identity: authCfg, StatePath: filepath.Join(root, "auth.db"), Host: "127.0.0.1", Port: authPort, Gateway: gwURL}
	startBackupService(t, authService.Run)

	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metaConfigs := make([]cluster.Config, 3)
	metaCommands := make([]*Command, 3)
	nodes := make([]*backupService, 3)
	startMeta := func(i int) {
		t.Helper()
		cfg := metaConfigs[i]
		c := metaCommands[i]
		nodes[i] = startBackupService(t, func(ctx context.Context) error { return (&MetaServer{command: c, Identity: cfg}).Run(ctx) })
	}
	for i := range nodes {
		name := fmt.Sprintf("meta-%d", i+1)
		metaConfigs[i] = load(name)
		c := backupMetaCommand(t, toml, filepath.Join(roles, name+".json"), addresses[i], filepath.Join(root, name))
		c.externalAuth, c.authServer = true, gwURL
		c.gatewayOptions = conf.GatewayOptions{Gateway: gwURL, Explicit: true}
		c.lease = 2 * time.Second
		c.maintenanceInterval = 100 * time.Millisecond
		metaCommands[i] = c
		startMeta(i)
	}
	dataNodes := make([]*backupService, 4)
	startData := func(i int) {
		t.Helper()
		id := fmt.Sprintf("data-%d", i+1)
		cfg := load(id)
		c := &Command{config: filepath.Join(roles, id+".json"), directory: filepath.Join(root, id), listen: backupFreeAddress(t), heartbeat: 40 * time.Millisecond, capabilities: "storage", gatewayOptions: conf.GatewayOptions{Gateway: gwURL, Explicit: true}}
		dataNodes[i] = startBackupService(t, func(ctx context.Context) error { return c.runData(ctx, cfg) })
	}
	for i := 0; i < 3; i++ {
		startData(i)
	}
	findLeader := func() int {
		t.Helper()
		client := &http.Client{Timeout: 400 * time.Millisecond}
		defer client.CloseIdleConnections()
		deadline := time.Now().Add(12 * time.Second)
		for time.Now().Before(deadline) {
			for i, node := range nodes {
				if node == nil || node.cancel == nil {
					continue
				}
				r, err := client.Get("http://" + addresses[i] + "/healthz")
				if err == nil {
					r.Body.Close()
					if r.StatusCode == 200 {
						return i
					}
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		for i := range nodes {
			r, err := http.Get("http://" + addresses[i] + "/replicaz")
			if err == nil {
				b, _ := io.ReadAll(r.Body)
				r.Body.Close()
				t.Log(i, string(b))
			}
		}
		t.Fatal("no active Meta quorum leader")
		return -1
	}
	leader := findLeader()
	backupWaitReady(t, gwURL)
	credentials := load("client")
	dial := func() *clusterfs.Client {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		for {
			c, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: gwURL, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, DataRoute: "proxy"})
			if err == nil {
				return c
			}
			if ctx.Err() != nil {
				t.Fatal(err)
			}
			time.Sleep(30 * time.Millisecond)
		}
	}
	want := bytes.Repeat([]byte("weighted raft persistent immutable data "), 4000)
	writeFile := func(name string) {
		t.Helper()
		c := dial()
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		f, err := c.CreateData(ctx, 1, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := f.WriteAt(ctx, want, 0); err != nil || n != len(want) {
			t.Fatal("write", n, err)
		}
		if err := f.Sync(ctx, true); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	readFile := func(name string) {
		t.Helper()
		c := dial()
		defer c.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		entry, err := c.Lookup(ctx, 1, name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := c.OpenData(ctx, entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		n, err := f.ReadAt(ctx, got, 0)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n != len(want) || !bytes.Equal(got, want) {
			t.Fatal("rebuilt file bytes differ")
		}
		if err := f.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	writeFile("before-failover")
	nodes[leader].stop(t)
	newLeader := findLeader()
	if newLeader == leader {
		t.Fatal("stopped Meta served as leader")
	}
	// Wait for the dynamic discovery registration to publish the new term.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		r, _ := http.Get(gwURL + "/healthz")
		if r != nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	readFile("before-failover")
	writeFile("after-failover")
	// Delete only this stopped replica's owned native stores and WAL. The
	// already-consumed bootstrap file must not recreate a fresh voting identity.
	if err := os.RemoveAll(filepath.Join(root, fmt.Sprintf("meta-%d", leader+1))); err != nil {
		t.Fatal(err)
	}
	startMeta(leader)
	deadline = time.Now().Add(8 * time.Second)
	for {
		r, err := http.Get("http://" + addresses[leader] + "/replicaz")
		var st cm.Status
		if err == nil {
			_ = json.NewDecoder(r.Body).Decode(&st)
			r.Body.Close()
			if st.Ready && st.VotingReady && st.Committed > 0 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("erased Meta did not rebuild its native domains")
		}
		time.Sleep(30 * time.Millisecond)
	}
	nodes[newLeader].stop(t)
	_ = findLeader()
	readFile("before-failover")
	readFile("after-failover")
	// With three replicas alive the existing maintenance loop can repair a
	// missing Data incarnation onto a newly registered spare.
	dataNodes[0].stop(t)
	startData(3)
	// Repair is asynchronous: allow the failed lease to expire and the new
	// spare to register before asserting the recovered read path.
	time.Sleep(2300 * time.Millisecond)
	readFile("after-failover")
}
