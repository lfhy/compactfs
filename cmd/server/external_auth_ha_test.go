package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

func TestPairedMetaExternalAuthFailureAndRecovery(t *testing.T) {
	root := t.TempDir()
	credentials := filepath.Join(root, "credentials")
	addresses := [2]string{backupFreeAddress(t), backupFreeAddress(t)}
	urls := [2]string{"http://" + addresses[0], "http://" + addresses[1]}
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", credentials, "--compute-nodes", "0", "--meta-server", urls[0], "--standby-server", urls[1]); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	materializePairedTestConfigs(t, credentials, "http://"+addresses[0], "http://"+addresses[1])
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	// Keep the listener stable while closing and reopening the production Auth
	// runtime, including its upgraded RPC connections and persistent state owner.
	var auth atomic.Pointer[clusterauth.Server]
	authHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if server := auth.Load(); server != nil {
			server.ServeHTTP(w, r)
			return
		}
		http.Error(w, "Auth stopped", http.StatusServiceUnavailable)
	}))
	t.Cleanup(authHTTP.Close)
	authConfig := clusterauth.Config{Identity: load("auth"), StatePath: filepath.Join(root, "auth", "state.db")}
	startAuth := func() {
		t.Helper()
		server, err := clusterauth.NewServer(authConfig)
		if err != nil {
			t.Fatal(err)
		}
		auth.Store(server)
	}
	stopAuth := func() {
		t.Helper()
		if server := auth.Swap(nil); server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Close(ctx); err != nil {
				t.Errorf("close Auth runtime: %v", err)
			}
		}
	}
	t.Cleanup(stopAuth)
	startAuth()
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metaConfigs := [2]cluster.Config{load("meta-a"), load("meta-b")}
	for i := 1; i >= 0; i-- {
		cfg := metaConfigs[i]
		command := backupMetaCommand(t, toml, filepath.Join(credentials, fmt.Sprintf("meta-%c.json", 'a'+i)), addresses[i], filepath.Join(root, fmt.Sprintf("meta-%d", i)))
		command.externalAuth, command.authServer = true, authHTTP.URL
		// External Auth also enables optional gateway registration. Confine its
		// retries to this isolated listener rather than the host's default gateway.
		command.gatewayOptions.Gateway = authHTTP.URL
		startBackupService(t, func(ctx context.Context) error { return command.runPairedMeta(ctx, cfg) })
	}
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("data-%d", i)
		cfg := load(id)
		command := &Command{directory: filepath.Join(root, id), listen: backupFreeAddress(t), heartbeat: 20 * time.Millisecond, capabilities: "storage"}
		startBackupService(t, func(ctx context.Context) error { return command.runData(ctx, cfg) })
	}
	backupWaitReady(t, urls[0])
	clientIdentity := load("client")
	clientConfig := clusterfs.ClientConfig{Server: urls[0], ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID, AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey, DataRoute: "direct"}
	dial := func() *clusterfs.Client {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client, err := clusterfs.Dial(ctx, clientConfig)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = client.Close() })
		return client
	}
	client := dial()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	file, err := client.CreateData(ctx, 1, "auth-recovery", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close(context.Background()) })
	want := bytes.Repeat([]byte("external Auth with paired Meta and RF3\n"), 700)
	if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
		t.Fatalf("initial direct write: bytes=%d error=%v", n, err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("initial direct readback: bytes=%d equal=%v error=%v", n, bytes.Equal(got, want), err)
	}
	stopAuth()
	probe, stop := context.WithTimeout(context.Background(), 3*time.Second)
	fresh, err := clusterfs.Dial(probe, clientConfig)
	stop()
	if fresh != nil {
		_ = fresh.Close()
	}
	if err == nil {
		t.Fatal("fresh client connection bypassed unavailable external Auth")
	}
	probe, stop = context.WithTimeout(context.Background(), 3*time.Second)
	node, err := cluster.DialRPC(probe, urls[0]+"/v1/control", load("data-1").RPCConfig())
	stop()
	if node != nil {
		_ = node.Close()
	}
	if err == nil {
		t.Fatal("fresh Data connection bypassed unavailable external Auth")
	}
	// Replica credentials are deliberately local so WAL status/recovery remains
	// possible while Auth is unavailable; client and node credentials above are not.
	replica := metaConfigs[1]
	probe, stop = context.WithTimeout(context.Background(), 3*time.Second)
	rpc, err := cluster.DialRPC(probe, urls[0]+"/v1/control", cluster.RPCClientConfig{ClusterID: replica.ClusterID, NodeID: replica.MetaNodeID, AccessKeyID: replica.ReplicaAccessKeyID, SecretAccessKey: replica.ReplicaSecretAccessKey})
	if err != nil {
		stop()
		t.Fatalf("local replica authentication depends on Auth: %v", err)
	}
	var status clustermeta.Response
	err = rpc.Call(probe, "authority.exchange", clustermeta.Request{Operation: "status", ClusterID: replica.ClusterID, NodeID: replica.ReplicaID}, &status)
	stop()
	_ = rpc.Close()
	if err != nil || !status.Status.Ready || !status.Status.Active {
		t.Fatalf("replica status while Auth unavailable: status=%+v error=%v", status.Status, err)
	}
	writeContext, stop := context.WithTimeout(context.Background(), 3*time.Second)
	n, err := file.WriteAt(writeContext, bytes.Repeat([]byte{'X'}, len(want)), 0)
	stop()
	if err == nil || n != 0 {
		t.Fatalf("existing handle wrote without a fresh Auth ticket: bytes=%d error=%v", n, err)
	}
	startAuth()
	recovered := dial()
	recoverContext, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	entry, err := recovered.Lookup(recoverContext, 1, "auth-recovery")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := recovered.OpenData(recoverContext, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	if n, err := reopened.ReadAt(recoverContext, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("failed write changed committed bytes: bytes=%d equal=%v error=%v", n, bytes.Equal(got, want), err)
	}
	next := bytes.Repeat([]byte("restarted Auth signs fresh grants\n"), 600)
	if n, err := reopened.WriteAt(recoverContext, next, 0); err != nil || n != len(next) {
		t.Fatalf("write after Auth restart: bytes=%d error=%v", n, err)
	}
	if err := reopened.Sync(recoverContext, true); err != nil {
		t.Fatal(err)
	}
	got = make([]byte, len(next))
	if n, err := reopened.ReadAt(recoverContext, got, 0); err != nil || n != len(got) || !bytes.Equal(got, next) {
		t.Fatalf("readback after Auth restart: bytes=%d equal=%v error=%v", n, bytes.Equal(got, next), err)
	}
}
