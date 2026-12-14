package server

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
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
	root := t.TempDir()
	metadataPath, cacheRoot := filepath.Join(root, "namespace.db"), filepath.Join(root, "cache")
	options, flags, err := storage.Flags("namespace-runtime", false)
	if err != nil {
		t.Fatal(err)
	}
	if err = flags.Parse([]string{"--config=", "--metadata", metadataPath, "--cache", cacheRoot, "--cache-bytes", "1MiB", "--writeback-bytes", "512KiB", "--chunk-size", "4KiB", "--codec", "raw", "--worker-mode", "local", "--metadata-backup=false", "--read-ahead", "0", "--read-cache-bytes", "0", "--workers", "1"}); err != nil {
		t.Fatal(err)
	}
	command := &Command{storage: options, compression: bindClusterCompressionFlags(flags, false), externalAuth: true, authServer: authHTTP.URL}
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
	engine, err := meta.OpenBolt(metadataPath, meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	services, err := command.openNamespaceServices(ctx, cfg, engine, store, authority, registry, auth.Issue, nil, auth.Lookup, cfg.Identities, registry.Handle, nil, nil, false)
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
	blocked := filepath.Join(cacheRoot+".namespaces", policy.ID)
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
	clientConfig.MetadataCache = &clusterfs.MetadataCacheConfig{TTL: time.Second}
	client, err := clusterfs.Dial(ctx, clientConfig)
	if err != nil {
		t.Fatal("retry after correcting cache setup:", err)
	}
	// Production namespace assembly must publish its own bounded journal feed;
	// enabling a cache must not depend on test-only ServerConfig callbacks.
	if _, err := client.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if err = client.Close(); err != nil {
		t.Fatal(err)
	}
	catalog, err = meta.ReadNamespaces(ctx, engine)
	if err != nil || len(catalog) != 2 || catalog[policy.Name] != policy.ID || len(services.SnapshotVolumes()) != 2 {
		t.Fatalf("successful setup did not publish matching catalog and volumes: %v, %v", catalog, err)
	}
}

func TestNamespaceAssemblyRawFirstAdvertisesIndependentWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir, _, auth, authHTTP := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	options, flags, err := storage.Flags("namespace-raw-first", false)
	if err != nil {
		t.Fatal(err)
	}
	if err = flags.Parse([]string{"--config=", "--metadata", filepath.Join(root, "namespace.db"), "--cache=", "--writeback=false", "--chunk-size", "4KiB", "--codec", "gzip", "--worker-mode", "local", "--metadata-backup=false", "--read-ahead", "0", "--read-cache-bytes", "0", "--workers", "1"}); err != nil {
		t.Fatal(err)
	}
	command := &Command{storage: options, compression: bindClusterCompressionFlags(flags, false), externalAuth: true, authServer: authHTTP.URL, rawFirst: true, rawFirstWorkers: 1}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: cfg.ClusterID, AuthEpoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation, Nodes: cfg.NodeKeys})
	if err != nil {
		t.Fatal(err)
	}
	registry, err := cluster.NewRegistry(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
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
	engine, err := meta.OpenBolt(filepath.Join(root, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	services, err := command.openNamespaceServices(ctx, cfg, engine, store, authority, registry, auth.Issue, nil, auth.Lookup, cfg.Identities, registry.Handle, nil, nil, false)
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
	var accessKey, secret string
	for key, identity := range cfg.Identities {
		if strings.Contains(strings.Join(identity.Roles, ","), "client") {
			accessKey, secret = key, identity.SecretAccessKey
			break
		}
	}
	if accessKey == "" || secret == "" {
		t.Fatal("initialized cluster has no client identity")
	}
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: httpServer.URL, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, NamespaceID: "", AccessKeyID: accessKey, SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if !client.HasRawFirst() {
		t.Fatal("raw-first assembly did not advertise the independent worker capability")
	}
}
