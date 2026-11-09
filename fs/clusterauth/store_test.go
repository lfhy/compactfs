package clusterauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

func adminConfig(t *testing.T) Config {
	cfg := testConfig(t)
	cfg.Identity.Identities["admin-ak"] = cluster.Identity{Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)}
	return cfg
}

func TestDatabaseAdministrationOverRPCAndStaleBootstrap(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	s, h := testServer(t, cfg)
	admin := testClient(t, cfg, h.URL, "admin-ak")
	meta := testClient(t, cfg, h.URL, "meta-ak")
	p, err := admin.CreateNamespace(ctx, NamespacePolicy{Name: "team", QuotaBytes: 1234, Workers: 2})
	if err != nil {
		t.Fatal(err)
	}
	key, err := admin.CreateKey(ctx, KeyRequest{NamespaceID: p.ID, Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := admin.CreateKey(ctx, KeyRequest{NamespaceID: p.ID, Principal: "alice", Roles: []string{"reader"}})
	if err != nil {
		t.Fatal(err)
	}
	keys, err := admin.ListKeys(ctx, p.ID)
	if err != nil || len(keys) != 2 {
		t.Fatalf("keys %+v %v", keys, err)
	}
	encoded, _ := json.Marshal(keys)
	if bytes.Contains(encoded, []byte(key.SecretAccessKey)) || bytes.Contains(encoded, []byte("secret")) {
		t.Fatal("list disclosed stored secret")
	}
	identity, err := meta.Lookup(key.AccessKeyID, "")
	if err != nil || identity.Revision != 1 || identity.NamespaceID != p.ID {
		t.Fatalf("lookup %+v %v", identity, err)
	}
	grant := testGrant()
	grant.NamespaceID = p.ID
	grant.VolumeID = "volume-one"
	issued, err := meta.Issue(ctx, key.AccessKeyID, grant)
	if err != nil {
		t.Fatal(err)
	}
	authority, _ := cfg.Identity.Authority()
	claims, _, err := authority.VerifyCredentials(issued.AccessKeyID, issued.SecurityToken, "data-1")
	if err != nil || claims.Grant.OriginAccessKeyID != key.AccessKeyID || claims.Grant.CredentialRevision != 1 {
		t.Fatalf("origin not bound %+v %v", claims, err)
	}
	if _, err = meta.Issue(ctx, second.AccessKeyID, grant); err == nil {
		t.Fatal("reader obtained write ticket")
	}
	rotated, err := admin.RotateKey(ctx, key.AccessKeyID)
	if err != nil || rotated.AccessKeyID == key.AccessKeyID || rotated.SecretAccessKey == key.SecretAccessKey {
		t.Fatalf("rotate %+v %v", rotated, err)
	}
	if _, err = meta.Issue(ctx, key.AccessKeyID, grant); err == nil {
		t.Fatal("old control session obtained a new ticket after rotation")
	}
	if err = admin.DeleteKey(ctx, second.AccessKeyID); err != nil {
		t.Fatal(err)
	}
	if err = admin.DisableNamespace(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = meta.Lookup(rotated.AccessKeyID, ""); err == nil {
		t.Fatal("disabled namespace authenticated")
	}
	catalog, err := admin.Catalog(ctx)
	if err != nil || len(catalog) != 2 {
		t.Fatalf("catalog %+v %v", catalog, err)
	}
	feed, err := admin.Revocations(ctx, 0)
	if err != nil || len(feed) != 4 {
		t.Fatalf("feed %+v %v", feed, err)
	}
	for _, entry := range feed {
		if !entry.Disabled {
			t.Fatalf("revocation failed closed %+v", entry)
		}
	}
	// The database owns identities after bootstrap, including generated keys and
	// deletion tombstones. Reusing the original deployment JSON cannot revive AKs.
	if err = s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	h.Close()
	cfg.Identity.Identities[second.AccessKeyID] = cluster.Identity{Principal: "resurrect", SecretAccessKey: second.SecretAccessKey, Roles: []string{"client"}}
	restarted, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close(ctx)
	if _, err = restarted.Lookup(second.AccessKeyID, ""); err == nil {
		t.Fatal("bootstrap JSON resurrected deleted identity")
	}
	catalog, err = restarted.Catalog(ctx)
	if err != nil || len(catalog) != 2 || !catalog[1].Disabled {
		t.Fatalf("catalog lost after restart %+v %v", catalog, err)
	}
	p = catalog[1]
	p.Disabled = false
	p.QuotaBytes = 999
	if _, err = restarted.UpdateNamespace(ctx, p); err != nil {
		t.Fatal(err)
	}
	got, err := restarted.Lookup(rotated.AccessKeyID, "")
	if err != nil || got.Revision != 3 {
		t.Fatalf("namespace revision gate %+v %v", got, err)
	}
	if _, err = restarted.Lookup(second.AccessKeyID, ""); err == nil {
		t.Fatal("namespace reenable resurrected deleted AK")
	}
}

func TestFailedCommitAndReplayDoNotPublishUnpersistedIdentity(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	s, _ := testServer(t, cfg)
	replicaCfg := cfg
	replicaCfg.StatePath = filepath.Join(t.TempDir(), "replica.db")
	replica, err := NewServer(replicaCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(ctx)
	var payload []byte
	failure := errors.New("replica unavailable")
	s.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		var err error
		payload, err = prepare(ctx, 9)
		if err != nil {
			return err
		}
		return failure
	})
	if _, err = s.CreateNamespace(ctx, NamespacePolicy{Name: "uncommitted"}); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	if catalog, _ := s.Catalog(ctx); len(catalog) != 1 {
		t.Fatal("uncommitted snapshot published")
	}
	if seq, _ := s.AppliedSequence(ctx); seq != 0 {
		t.Fatal("failed commit advanced sequence")
	}
	var invalid mutation
	if err = decodeRecord(payload, &invalid); err != nil {
		t.Fatal(err)
	}
	invalid.Namespaces[0].Record.Policy.QuotaBytes = -1
	corrupt, _ := encodeRecord(invalid)
	if err = replica.Apply(ctx, 8, corrupt); err == nil {
		t.Fatal("invalid persisted policy accepted")
	}
	if catalog, _ := replica.Catalog(ctx); len(catalog) != 1 {
		t.Fatal("failed transaction published a policy")
	}
	if err = replica.db.View(func(tx *bolt.Tx) error {
		snapshot, err := readSnapshot(tx)
		if err == nil && len(snapshot.namespaces) != 1 {
			t.Fatal("failed transaction changed database")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The exact prepared payload is sufficient for a fresh replica; revisions
	// prevent applying it against a different identity database.
	if err = replica.Apply(ctx, 9, payload); err != nil {
		t.Fatal(err)
	}
	if err = replica.Apply(ctx, 9, payload); err != nil {
		t.Fatal("identical replay not idempotent", err)
	}
	if seq, _ := replica.AppliedSequence(ctx); seq != 9 {
		t.Fatal(seq)
	}
	s.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		p, err := prepare(ctx, 10)
		if err != nil {
			return err
		}
		return s.Apply(ctx, 10, p)
	})
	if _, err = s.CreateNamespace(ctx, NamespacePolicy{Name: "committed"}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = s.CreateKey(canceled, KeyRequest{Principal: "canceled"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestRevokedAdminConnectionAndCredentialExpiryBoundTickets(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	server, http := testServer(t, cfg)
	admin := testClient(t, cfg, http.URL, "admin-ak")
	deadline := time.Now().Add(30 * time.Second)
	key, err := admin.CreateKey(ctx, KeyRequest{Principal: "short-lived", Expires: deadline})
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := server.Issue(ctx, key.AccessKeyID, testGrant())
	if err != nil {
		t.Fatal(err)
	}
	if !ticket.Expiration.Equal(deadline) {
		t.Fatalf("ticket outlives credential: %s versus %s", ticket.Expiration, deadline)
	}
	if err = admin.DisableKey(ctx, "admin-ak"); err != nil {
		t.Fatal(err)
	}
	if _, err = admin.Catalog(ctx); err == nil {
		t.Fatal("revoked admin reused authenticated control session")
	}
	if _, err = admin.CreateNamespace(ctx, NamespacePolicy{Name: "revoked-admin"}); err == nil {
		t.Fatal("revoked admin mutated persistent catalog")
	}
}

func TestLegacyGenerationMigrationAndSnapshotRestore(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	db, err := bolt.Open(cfg.StatePath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	old, _ := json.Marshal(persistedState{cluster.ProtocolVersion, cfg.Identity.ClusterID, 1, cfg.Identity.Incarnation})
	if err = db.Update(func(tx *bolt.Tx) error {
		b, e := tx.CreateBucket([]byte("authority"))
		if e != nil {
			return e
		}
		return b.Put([]byte("generation"), old)
	}); err != nil {
		t.Fatal(err)
	}
	db.Close()
	s, _ := testServer(t, cfg)
	if err = s.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	var image bytes.Buffer
	if err = s.Snapshot(ctx, &image); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(t.TempDir(), "new", "auth.db")
	if err = Restore(ctx, bytes.NewReader(image.Bytes()), restored, cfg.Identity); err == nil {
		t.Fatal("same generation disaster restore accepted")
	}
	if _, err = os.Stat(restored); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed restore published target")
	}
	next := cfg.Identity
	next.AuthEpoch++
	next.Incarnation = "new-generation"
	if err = Restore(ctx, bytes.NewReader(image.Bytes()), restored, next); err != nil {
		t.Fatal(err)
	}
	recovered, err := NewServer(Config{Identity: next, StatePath: restored})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = recovered.Lookup("client-ak", ""); err == nil {
		t.Fatal("restore revived revoked AK")
	}
	recovered.Close(ctx)
	if err = Restore(ctx, bytes.NewReader(image.Bytes()), restored, next); err == nil {
		t.Fatal("restore replaced existing state")
	}
	replica := filepath.Join(t.TempDir(), "replica.db")
	if err = ReplicaRestoreExactGeneration(ctx, bytes.NewReader(image.Bytes()), replica, cfg.Identity); err != nil {
		t.Fatal(err)
	}
	corrupt := append([]byte(nil), image.Bytes()...)
	corrupt[len(corrupt)/2] ^= 1
	if err = Restore(ctx, bytes.NewReader(corrupt), filepath.Join(t.TempDir(), "bad.db"), next); err == nil {
		t.Fatal("damaged snapshot accepted")
	}
	if err = s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	var offline bytes.Buffer
	if err = SnapshotFile(ctx, cfg.StatePath, &offline); err != nil {
		t.Fatal(err)
	}
	db, err = bolt.Open(cfg.StatePath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("authority")) != nil {
			t.Fatal("old Auth binary could reopen migrated state")
		}
		return nil
	})
}

func TestConcurrentLookupNamespacePolicyAndRevocation(t *testing.T) {
	ctx := context.Background()
	s, _ := testServer(t, adminConfig(t))
	p, err := s.CreateNamespace(ctx, NamespacePolicy{Name: "concurrent"})
	if err != nil {
		t.Fatal(err)
	}
	key, err := s.CreateKey(ctx, KeyRequest{NamespaceID: p.ID, Principal: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				_, _ = s.Lookup(key.AccessKeyID, "")
				_, _ = s.Catalog(ctx)
				_, _ = s.Revocations(ctx, 0)
			}
		}()
	}
	for i := range 8 {
		p.Disabled = i%2 == 0
		p, err = s.UpdateNamespace(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if got, err := s.Lookup(key.AccessKeyID, ""); err != nil || got.Revision != 9 {
		t.Fatalf("last snapshot %+v %v", got, err)
	}
}
