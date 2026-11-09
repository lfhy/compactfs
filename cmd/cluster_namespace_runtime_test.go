package cmd

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/clusterdata"
	"github.com/lfhy/compactfs/fs/clusterfs"
	"github.com/lfhy/compactfs/fs/clusterstore"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestNamespaceCacheFailureDoesNotPublishUninitializedCatalog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dir, _, auth, authHTTP := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	options, flags, err := storageFlags("namespace-runtime", false)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	options.metadataPath = filepath.Join(root, "namespace.db")
	options.cacheRoot = filepath.Join(root, "cache")
	options.cacheBytesText, options.writebackBytesText = "1MiB", "512KiB"
	options.chunkSizeText, options.codecName, options.workerMode = "4KiB", "raw", "local"
	options.metadataBackup, options.readAhead, options.readCacheText = false, 0, "0"
	options.workers = 1
	command := &serverCommand{storage: options, compression: bindClusterCompressionFlags(flags, false), externalAuth: true, authServer: authHTTP.URL}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: cfg.ClusterID, AuthEpoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation, Nodes: cfg.NodeKeys})
	if err != nil {
		t.Fatal(err)
	}
	registry, _ := cluster.NewRegistry(time.Minute)
	data, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	store, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(root, "placement.db"), Client: data, Nodes: func() []clusterstore.Member { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := meta.OpenBolt(options.metadataPath, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	services, err := command.openNamespaceServices(ctx, cfg, engine, store, authority, registry, auth.Issue, auth.Lookup, cfg.Identities, registry.Handle, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := services.Close(); err != nil {
			t.Error(err)
		}
	}()
	httpServer := httptest.NewServer(services.Files)
	defer httpServer.Close()
	policy, err := auth.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "new-account"})
	if err != nil {
		t.Fatal(err)
	}
	key, err := auth.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: policy.ID, Principal: "new-client", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	blocked := filepath.Join(options.cacheRoot+".namespaces", policy.ID)
	if err = os.MkdirAll(filepath.Dir(blocked), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(blocked, []byte("owned cache failure injection"), 0600); err != nil {
		t.Fatal(err)
	}
	clientConfig := clusterfs.ClientConfig{Server: httpServer.URL, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, NamespaceID: policy.ID, AccessKeyID: key.AccessKeyID, SecretAccessKey: key.SecretAccessKey}
	if client, err := clusterfs.Dial(ctx, clientConfig); err == nil {
		client.Close()
		t.Fatal("namespace with unusable cache unexpectedly opened")
	}
	catalog, err := meta.ReadNamespaces(ctx, engine)
	if err != nil || len(catalog) != 1 || len(services.SnapshotVolumes()) != 1 {
		t.Fatalf("failed setup poisoned the durable backup catalog: %v, %v", catalog, err)
	}
	if err = os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	client, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal("retry after correcting cache setup:", err)
	}
	if err = client.Close(); err != nil {
		t.Fatal(err)
	}
	catalog, err = meta.ReadNamespaces(ctx, engine)
	if err != nil || len(catalog) != 2 || catalog[policy.Name] != policy.ID || len(services.SnapshotVolumes()) != 2 {
		t.Fatalf("successful setup did not publish matching catalog and volumes: %v, %v", catalog, err)
	}
}
