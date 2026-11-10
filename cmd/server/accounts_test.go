package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestAccountCacheAdmitsNewNamespaceBeforeRefreshTickAndRevokesOldSession(t *testing.T) {
	dir, _, auth, http := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{externalAuth: true, authServer: http.URL}
	cache, err := command.openAccounts(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	policy, err := auth.CreateNamespace(context.Background(), clusterauth.NamespacePolicy{Name: "online"})
	if err != nil {
		t.Fatal(err)
	}
	key, err := auth.CreateKey(context.Background(), clusterauth.KeyRequest{NamespaceID: policy.ID, Principal: "user", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	principal := cluster.Principal{ID: key.Principal, AccessKeyID: key.AccessKeyID, NamespaceID: policy.ID, Roles: key.Roles, Revision: key.Revision}
	if err = cache.Authorize(context.Background(), principal); err != nil {
		t.Fatal("new namespace required periodic refresh before mount:", err)
	}
	if err = auth.DisableKey(context.Background(), key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if err = cache.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err = cache.Authorize(context.Background(), principal); err == nil {
		t.Fatal("old authenticated connection survived revocation")
	}
}

func TestRevocationAcknowledgementUsesOneSnapshotAcrossNodes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dir, _, auth, authHTTP := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataNodeIDs = cfg.DataNodeIDs[:2]
	cache, err := (&Command{externalAuth: true, authServer: authHTTP.URL}).openAccounts(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	key, err := auth.CreateKey(ctx, clusterauth.KeyRequest{Principal: "revoke", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = auth.DisableKey(ctx, key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if err = cache.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	_, baseline := cache.revocationSnapshot()
	registry, _ := cluster.NewRegistry(time.Minute)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce, enteredOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	gates := []*cluster.RevocationGate{}
	for i, id := range cfg.DataNodeIDs {
		dataCfg, err := cluster.LoadConfig(filepath.Join(dir, fmt.Sprintf("data-%d.json", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		gate, err := cluster.OpenPersistentGate(filepath.Join(t.TempDir(), "gate.json"), dataCfg)
		if err != nil {
			t.Fatal(err)
		}
		revocations, err := cluster.OpenRevocationGate(filepath.Join(t.TempDir(), "revisions.db"), gate)
		if err != nil {
			t.Fatal(err)
		}
		gates = append(gates, revocations)
		mux := http.NewServeMux()
		mux.Handle("/v1/authority/gate", gate)
		mux.Handle("/v1/authority/revocations", revocations)
		index := i
		httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if index == 0 && r.URL.Path == "/v1/authority/revocations" {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			mux.ServeHTTP(w, r)
		}))
		defer func() {
			releaseOnce.Do(func() { close(release) })
			httpServer.Close()
		}()
		node := cluster.NodeRegistration{NodeID: id, StorageIncarnation: "disk", Endpoints: []string{httpServer.URL}}
		payload, _ := json.Marshal(node)
		if _, err = registry.Handle(ctx, cluster.Principal{ID: id, Roles: []string{"node"}}, "node.register", payload); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan struct {
		value any
		err   error
	}, 1)
	go func() {
		v, err := cache.Handler(registry, nil)(ctx, cluster.Principal{Roles: []string{"admin"}}, "authority.revocations.sync", nil)
		done <- struct {
			value any
			err   error
		}{v, err}
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first node did not enter synchronization")
	}
	key2, err := auth.CreateKey(ctx, clusterauth.KeyRequest{Principal: "later", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = auth.DisableKey(ctx, key2.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if err = cache.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	releaseOnce.Do(func() { close(release) })
	result := <-done
	if result.err != nil {
		t.Fatal(result.err)
	}
	encoded, _ := json.Marshal(result.value)
	var acknowledgement struct{ Sequence uint64 }
	if err = json.Unmarshal(encoded, &acknowledgement); err != nil || acknowledgement.Sequence != baseline {
		t.Fatalf("acknowledged an unsynchronized cursor: %s, baseline %d, %v", encoded, baseline, err)
	}
	for _, gate := range gates {
		if seq, err := gate.Sequence(); err != nil || seq != baseline {
			t.Fatalf("nodes did not install the same snapshot: %d, %v", seq, err)
		}
	}
}

func TestOnlineCatalogRenamePreservesInitializedIDsAndOmitsUnopenedAccounts(t *testing.T) {
	ctx := context.Background()
	dir, _, auth, http := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	policy, err := auth.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "initial"})
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{externalAuth: true, authServer: http.URL}
	cache, err := command.openAccounts(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	engine := meta.NewMemoryEngine()
	defer engine.Close()
	if err = meta.EnsureNamespaces(ctx, engine, map[string]string{policy.Name: policy.ID}); err != nil {
		t.Fatal(err)
	}
	services := &namespaceServices{accounts: cache, Volumes: []clusterbackup.Namespace{{ID: ""}, {ID: policy.ID, Name: policy.Name}}}
	policy.Name = "renamed"
	if _, err = auth.UpdateNamespace(ctx, policy); err != nil {
		t.Fatal(err)
	}
	if _, err = auth.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "unopened"}); err != nil {
		t.Fatal(err)
	}
	if err = cache.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err = services.reconcileCatalog(ctx, engine); err != nil {
		t.Fatal(err)
	}
	names, err := meta.ReadNamespaces(ctx, engine)
	if err != nil || len(names) != 2 || names["renamed"] != policy.ID {
		t.Fatalf("initialized catalog = %v, %v", names, err)
	}
	if _, old := names["initial"]; old || services.SnapshotVolumes()[1].Name != "renamed" {
		t.Fatal("backup header and durable catalog retained the previous display name")
	}
}

func TestRevocationAcknowledgementDrainsPreviouslyAuthorizedRequests(t *testing.T) {
	dir, _, auth, http := authManageFixture(t)
	cfg, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{externalAuth: true, authServer: http.URL}
	cache, err := command.openAccounts(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	cache.cfg.DataNodeIDs = nil
	key, err := auth.CreateKey(context.Background(), clusterauth.KeyRequest{Principal: "user", Roles: []string{"client"}})
	if err != nil {
		t.Fatal(err)
	}
	p := cluster.Principal{ID: key.Principal, AccessKeyID: key.AccessKeyID, Roles: key.Roles, Revision: key.Revision}
	release, err := cache.Begin(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	if err = auth.DisableKey(context.Background(), key.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	registry, _ := cluster.NewRegistry(time.Minute)
	handler := cache.Handler(registry, nil)
	done := make(chan error, 1)
	go func() {
		_, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "authority.revocations.sync", nil)
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for cache.pendingWriters.Load() == 0 {
		if time.Now().After(deadline) {
			release()
			t.Fatal("sync did not enter revocation barrier")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done:
		release()
		t.Fatalf("revocation acknowledged an old request still executing: %v", err)
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if unlock, err := cache.Begin(ctx, p); err == nil {
		unlock()
		release()
		t.Fatal("new reader starved pending revocation")
	}
	release()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if unlock, err := cache.Begin(context.Background(), p); err == nil {
		unlock()
		t.Fatal("old principal admitted after revocation ACK")
	}
}
