package server

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestClusterCoreDeadDataFailsSyncWithoutHanging(t *testing.T) {
	dir := initializedCluster(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	authority, err := cfg.Authority()
	if err != nil {
		t.Fatal(err)
	}
	var servers []*httptest.Server
	var members []clusterstore.Member
	for i := 1; i <= 3; i++ {
		id := fmt.Sprintf("data-%d", i)
		inc := fmt.Sprintf("disk-%d", i)
		keys := cfg.NodeKeys[id]
		s, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: inc, Backend: backend.NewMemory(), StagingDir: t.TempDir(), Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			return verifyDataRequest(authority, r, op, tr)
		}, SignReceipt: func(r clusterdata.Receipt) (string, error) {
			return cluster.SignReceipt(keys.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
		}, SignResponse: signDataResponse(authority)})
		if err != nil {
			t.Fatal(err)
		}
		h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if id != "data-1" && r.Method == http.MethodPut {
				timer := time.NewTimer(5 * time.Millisecond)
				defer timer.Stop()
				select {
				case <-r.Context().Done():
					return
				case <-timer.C:
				}
			}
			s.ServeHTTP(w, r)
		}))
		defer h.Close()
		servers = append(servers, h)
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: inc, Endpoints: []string{h.URL}, Healthy: true})
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClient(authority), VerifyResponse: verifyDataResponse(authority), VerifyReceipt: func(r clusterdata.Receipt) error {
		return cluster.VerifyReceipt(cfg.NodeKeys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(t.TempDir(), "objects.db"), Nodes: func() []clusterstore.Member { return members }, Client: client})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	namespace, err := meta.OpenNamespace(context.Background(), meta.NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	filesystem, err := core.New(core.Config{Namespace: namespace, Chunks: &chunk.Store{Backend: store, Codec: codec.Raw{}, MaxAttempts: 1}, ChunkSize: 1 << 20, Workers: 2, WriteQueue: 8, Read: &core.ReadConfig{Workers: 2}, SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	defer filesystem.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	file, err := filesystem.CreateFile(ctx, 1, "before", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("before failure"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	servers[0].Close()
	remoteServer, err := clusterfs.NewServer(clusterfs.ServerConfig{FileSystem: filesystem, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Authority: authority, Keys: cfg.Identities})
	if err != nil {
		t.Fatal(err)
	}
	defer remoteServer.Close(context.Background())
	httpServer := httptest.NewServer(remoteServer)
	defer httpServer.Close()
	clientConfig, err := cluster.LoadConfig(filepath.Join(dir, "client.json"))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: httpServer.URL, ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, AccessKeyID: clientConfig.AccessKeyID, SecretAccessKey: clientConfig.SecretAccessKey})
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	remoteFile, err := remote.CreateData(ctx, 1, "after", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := remoteFile.WriteAt(ctx, bytes.Repeat([]byte("dead node must not acknowledge"), 1024), 0); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	syncErr := remoteFile.Sync(ctx, true)
	if syncErr == nil {
		t.Fatal("RF3 sync succeeded with one dead Data")
	}
	if core.Errno(syncErr) == syscall.EINTR && ctx.Err() == nil {
		t.Fatal("internal replica cancellation escaped as EINTR; fsync callers may retry forever")
	}
	if time.Since(started) > time.Second {
		t.Fatalf("dead Data sync took %s", time.Since(started))
	}
	_ = remoteFile.CloseLocal(ctx)
}
