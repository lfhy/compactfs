package server

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/replica"
)

func TestEventualMetaOnlineAuthCatalogReplaysAllNamespaces(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dir, _, _, authHTTP := authManageFixture(t)
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(dir, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	cfg, admin := load("meta"), load("admin")
	onlineAuth, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: authHTTP.URL, Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation, RPC: admin.RPCConfig()})
	if err != nil {
		t.Fatal(err)
	}
	defer onlineAuth.Close()
	createAccount := func(name string) (clusterauth.NamespacePolicy, clusterauth.CreatedCredential) {
		t.Helper()
		policy, err := onlineAuth.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: name})
		if err != nil {
			t.Fatal(err)
		}
		key, err := onlineAuth.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: policy.ID, Principal: name + "-client", Roles: []string{"client"}})
		if err != nil {
			t.Fatal(err)
		}
		return policy, key
	}
	first, firstKey := createAccount("team-a")
	second, secondKey := createAccount("team-b")
	otherKey, err := onlineAuth.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: first.ID, Principal: "team-a-other", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	if firstKey.AccessKeyID == otherKey.AccessKeyID {
		t.Fatal("Auth reused an access key for the second client")
	}
	cfg.MultiUser = true
	cfg.Namespaces = map[string]string{first.Name: first.ID, second.Name: second.ID}

	root := t.TempDir()
	metadataPath, followerPath := filepath.Join(root, "home.db"), filepath.Join(root, "follower.db")
	opts, flags, err := storage.Flags("eventual-accounts", false)
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{storage: opts, compression: bindClusterCompressionFlags(flags, false), eventual: bindEventualMetaFlags(flags), externalAuth: true, authServer: authHTTP.URL}
	if err := flags.Parse([]string{"--config=", "--metadata", metadataPath, "--metadata-engine", meta.EngineNative, "--cache=", "--writeback=false", "--metadata-backup=false", "--chunk-size", "4KiB", "--codec", "raw", "--worker-mode", "local", "--read-ahead", "0", "--read-cache-bytes", "0", "--workers", "1", "--meta-consistency=eventual", "--replica-peers=copy@http://127.0.0.1:1"}); err != nil {
		t.Fatal(err)
	}
	homeConfig, err := command.eventual.HomeConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	openNative := func(path string) meta.Engine {
		t.Helper()
		engine, err := meta.Open(meta.Options{Path: path, Engine: meta.EngineNative, SyncPolicy: meta.SyncNever})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := engine.Close(); err != nil {
				t.Error(err)
			}
		})
		return engine
	}
	// Home must own the fresh engine before catalog, format or scope initialization.
	base := openNative(metadataPath)
	home, err := replica.NewHomeEngine(ctx, base, homeConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	if position, err := home.Position(ctx); err != nil || position.Sequence != 0 {
		t.Fatalf("Home did not start from an empty stream: %+v %v", position, err)
	}
	authority, err := cfg.Authority()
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
	issuer, _, authenticate, keys, closeAuth, err := command.metaAuthentication(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeAuth()
	services, err := command.openNamespaceServices(ctx, cfg, home, store, authority, registry, issuer, nil, authenticate, keys, registry.Handle, nil, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	servicesClosed := false
	defer func() {
		if !servicesClosed {
			if err := services.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	fileHTTP := httptest.NewServer(services.Files)
	defer fileHTTP.Close()
	var clients []*clusterfs.Client
	defer func() {
		for _, client := range clients {
			_ = client.Close()
		}
	}()
	dial := func(key clusterauth.CreatedCredential, policy option.ConsistencyConfig) (*clusterfs.Client, error) {
		client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: fileHTTP.URL, ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, NamespaceID: key.NamespaceID, AccessKeyID: key.AccessKeyID, SecretAccessKey: key.SecretAccessKey, Consistency: policy})
		if client != nil {
			clients = append(clients, client)
		}
		return client, err
	}
	open := func(key clusterauth.CreatedCredential) *clusterfs.Client {
		t.Helper()
		client, err := dial(key, option.ConsistencyConfig{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch})
		if err != nil {
			t.Fatal(err)
		}
		if fence := client.HomeWriter(); fence.Epoch != homeConfig.HomeEpoch || fence.MinSeq == 0 {
			t.Fatalf("named child lost its Home fence: %+v", fence)
		}
		return client
	}
	firstClient, otherClient, secondClient := open(firstKey), open(otherKey), open(secondKey)
	if firstClient.VolumeID() != otherClient.VolumeID() || firstClient.VolumeID() == secondClient.VolumeID() {
		t.Fatal("access keys did not share exactly their own namespace volume")
	}
	firstEntry, err := firstClient.Create(ctx, 1, "shared", meta.KindFile, 0o640, 17, 23)
	if err != nil {
		t.Fatal(err)
	}
	secondEntry, err := secondClient.Create(ctx, 1, "shared", meta.KindFile, 0o600, 31, 37)
	if err != nil {
		t.Fatal(err)
	}
	assertEntry := func(client *clusterfs.Client, name string, want meta.Entry) {
		t.Helper()
		got, err := client.Lookup(ctx, 1, name)
		if err != nil || got.Inode != want.Inode || got.Mode != want.Mode || got.UID != want.UID || got.GID != want.GID {
			t.Fatalf("isolated entry %q=%+v want=%+v err=%v", name, got, want, err)
		}
	}
	assertEntry(otherClient, "shared", firstEntry)
	assertEntry(secondClient, "shared", secondEntry)
	if err := otherClient.RenameEntry(ctx, 1, "shared", 1, "renamed"); err != nil {
		t.Fatal(err)
	}
	assertEntry(firstClient, "renamed", firstEntry)
	assertEntry(secondClient, "shared", secondEntry)
	if _, err := firstClient.Lookup(ctx, 1, "shared"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("one tenant's old path survived rename: %v", err)
	}
	beforeDynamic, err := home.Position(ctx)
	if err != nil {
		t.Fatal(err)
	}
	created, createdKey := createAccount("online-team")
	wantCatalog := map[string]string{"": "", first.Name: first.ID, second.Name: second.ID}
	if catalog, err := meta.ReadNamespaces(ctx, home); err != nil || !reflect.DeepEqual(catalog, wantCatalog) || len(services.SnapshotVolumes()) != 3 {
		t.Fatalf("unopened Auth namespace was published to storage: %v %v", catalog, err)
	}
	createdClient := open(createdKey)
	if _, err := createdClient.Lookup(ctx, 1, "shared"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("new child inherited another tenant's path: %v", err)
	}
	createdEntry, err := createdClient.Create(ctx, 1, "shared", meta.KindFile, 0o644, 41, 43)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := createdClient.Create(ctx, 1, "removed", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := createdClient.Unlink(ctx, 1, "removed", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	assertEntry(createdClient, "shared", createdEntry)
	assertEntry(secondClient, "shared", secondEntry)
	wantCatalog[created.Name] = created.ID
	if catalog, err := meta.ReadNamespaces(ctx, home); err != nil || !reflect.DeepEqual(catalog, wantCatalog) || len(services.SnapshotVolumes()) != 4 {
		t.Fatalf("online Auth namespace was not initialized and published: %v %v", catalog, err)
	}
	position, err := home.Position(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []clusterauth.CreatedCredential{firstKey, otherKey, secondKey, createdKey} {
		if _, err := dial(key, option.ConsistencyConfig{}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("strict client accepted named eventual child %q: %v", key.NamespaceID, err)
		}
		client, err := dial(key, option.ConsistencyConfig{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch, MinSeq: position.Sequence})
		if err != nil {
			t.Fatal(err)
		}
		if fence := client.HomeWriter(); fence != (option.HomeWriter{Epoch: homeConfig.HomeEpoch, MinSeq: position.Sequence}) {
			t.Fatalf("named child did not publish the current Home cursor: fence=%+v", fence)
		}
		if _, err := dial(key, option.ConsistencyConfig{Mode: option.ConsistencyEventual, HomeEpoch: homeConfig.HomeEpoch + "/other"}); !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("named child accepted a different Home epoch: %v", err)
		}
	}
	type namespaceState struct {
		snapshot meta.Snapshot
		volumeID string
	}
	want := make(map[string]namespaceState)
	for _, id := range wantCatalog {
		runtime := services.byID[id]
		want[id] = namespaceState{snapshot: runtime.FileSystem.Namespace().Snapshot(), volumeID: runtime.FileSystem.VolumeID()}
	}
	for _, client := range clients {
		if err := client.Close(); err != nil {
			t.Fatal(err)
		}
	}
	fileHTTP.Close()
	if err := services.Close(); err != nil {
		t.Fatal(err)
	}
	servicesClosed = true

	follower := openNative(followerPath)
	if err := meta.InitMutationReplica(ctx, follower, homeConfig); err != nil {
		t.Fatal(err)
	}
	outbox, err := meta.NewOutbox(home.Base(), homeConfig.Domain)
	if err != nil {
		t.Fatal(err)
	}
	var last, catalogSequence uint64
	for {
		events, err := outbox.Read(ctx, last, meta.MaxMutationEventReadLimit)
		if err != nil {
			t.Fatal(err)
		}
		if len(events) == 0 {
			break
		}
		for _, event := range events {
			if event.Sequence != last+1 || event.HomeEpoch != homeConfig.HomeEpoch || event.HomeIncarnation != cfg.Incarnation {
				t.Fatalf("shared Home stream lost sequence or identity at %d: %+v", last, event)
			}
			if err := meta.ApplyMutationEvent(ctx, follower, event); err != nil {
				t.Fatalf("replay event %d: %v", event.Sequence, err)
			}
			catalog, err := meta.ReadNamespaces(ctx, follower)
			if err != nil {
				t.Fatal(err)
			}
			if catalogSequence == 0 && catalog[created.Name] == created.ID {
				catalogSequence = event.Sequence
			}
			last = event.Sequence
		}
	}
	if catalogSequence <= beforeDynamic.Sequence || catalogSequence > position.Sequence {
		t.Fatalf("dynamic catalog addition was not captured before publication: catalog=%d before=%d published=%d", catalogSequence, beforeDynamic.Sequence, position.Sequence)
	}
	if final, err := home.Position(ctx); err != nil || final.Sequence != last {
		t.Fatalf("replay omitted Home mutations: final=%+v replayed=%d err=%v", final, last, err)
	}
	if err := home.Close(); err != nil {
		t.Fatal(err)
	}
	if err := follower.Close(); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{metadataPath, followerPath} {
		reopened := openNative(path)
		wantPosition := meta.MutationPosition{HomeIncarnation: cfg.Incarnation, HomeEpoch: homeConfig.HomeEpoch, Sequence: last}
		if path == metadataPath {
			recovered, err := replica.NewHomeEngine(ctx, reopened, homeConfig)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = recovered.Close() })
			if got, err := recovered.Position(ctx); err != nil || got != wantPosition {
				t.Fatalf("Home lost its durable cursor: %+v want=%+v err=%v", got, wantPosition, err)
			}
			reopened = recovered
		} else {
			if err := meta.InitMutationReplica(ctx, reopened, homeConfig); err != nil {
				t.Fatal(err)
			}
			if got, err := meta.ReadMutationPosition(ctx, reopened, homeConfig.Domain); err != nil || got != wantPosition {
				t.Fatalf("follower lost its pinned durable cursor: %+v want=%+v err=%v", got, wantPosition, err)
			}
		}
		if catalog, err := meta.ReadNamespaces(ctx, reopened); err != nil || !reflect.DeepEqual(catalog, wantCatalog) {
			t.Fatalf("reopened %s catalog=%v want=%v err=%v", filepath.Base(path), catalog, wantCatalog, err)
		}
		for id, state := range want {
			scoped, err := meta.Scope(reopened, id)
			if err != nil {
				t.Fatal(err)
			}
			ns, err := meta.OpenNamespace(ctx, scoped)
			if err != nil || ns.VolumeID() != state.volumeID || !reflect.DeepEqual(ns.Snapshot(), state.snapshot) {
				t.Fatalf("reopened %s lost full namespace %q or its volume: %v", filepath.Base(path), id, err)
			}
		}
	}
}
