package clusterauth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func openSeedTestServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func TestReplicationSeedCanonicalReplayAndFailedPublication(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	a := openSeedTestServer(t, cfg)
	second := cfg
	second.StatePath = filepath.Join(t.TempDir(), "second.db")
	b := openSeedTestServer(t, second)
	seed, err := a.ReplicationSeed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	equal, err := b.ReplicationSeed(ctx)
	if err != nil || !bytes.Equal(seed, equal) {
		t.Fatal("log seed depends on bbolt/map layout", err)
	}
	before, _ := b.ReplicationDigest(ctx)
	oldSnapshot := b.snapshot.Load()
	var malformed replicationSeed
	if err = decodeRecord(seed[len(replicationSeedMagic):], &malformed); err != nil {
		t.Fatal(err)
	}
	malformed.Credentials[0].Secret = "short"
	encoded, _ := encodeRecord(malformed)
	if err = b.Apply(ctx, 1, append(append([]byte(nil), replicationSeedMagic...), encoded...)); err == nil {
		t.Fatal("invalid seed committed")
	}
	after, _ := b.ReplicationDigest(ctx)
	if before != after || b.snapshot.Load() != oldSnapshot {
		t.Fatal("failed seed changed persisted state or published RAM")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err = b.Apply(canceled, 1, seed); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation ignored: %v", err)
	}
	for _, server := range []*Server{a, b} {
		if err = server.Apply(ctx, 1, seed); err != nil {
			t.Fatal(err)
		}
		if err = server.Apply(ctx, 1, seed); err != nil {
			t.Fatal("seed replay was not idempotent", err)
		}
	}
	var next []byte
	a.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		var err error
		next, err = prepare(ctx, 2)
		if err != nil {
			return err
		}
		return errors.Join(a.Apply(ctx, 2, next), b.Apply(ctx, 2, next))
	})
	if err = a.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	fresh := cfg
	fresh.StatePath = filepath.Join(t.TempDir(), "fresh.db")
	c := openSeedTestServer(t, fresh)
	if err = c.Apply(ctx, 1, seed); err != nil {
		t.Fatal(err)
	}
	if err = c.Apply(ctx, 2, next); err != nil {
		t.Fatal(err)
	}
	want, _ := a.ReplicationDigest(ctx)
	for _, replica := range []*Server{b, c} {
		got, _ := replica.ReplicationDigest(ctx)
		if got != want {
			t.Fatal("complete log failed to rebuild native account state")
		}
		if _, err = replica.Lookup("client-ak", ""); err == nil {
			t.Fatal("log replay revived disabled AK")
		}
	}
}

func TestReplicationSeedPreservesStrictRecoveryAndRetirement(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	source := openSeedTestServer(t, cfg)
	policy, err := source.CreateNamespace(ctx, NamespacePolicy{Name: "team", QuotaBytes: 5678})
	if err != nil {
		t.Fatal(err)
	}
	key, err := source.CreateKey(ctx, KeyRequest{NamespaceID: policy.ID, Principal: "alice"})
	if err != nil {
		t.Fatal(err)
	}
	var backup bytes.Buffer
	if err = source.Snapshot(ctx, &backup); err != nil {
		t.Fatal(err)
	}
	recovered := cfg
	recovered.Identity.AuthEpoch++
	recovered.Identity.Incarnation = "recovered-generation"
	recovered.StatePath = filepath.Join(t.TempDir(), "recovered.db")
	if err = Restore(ctx, bytes.NewReader(backup.Bytes()), recovered.StatePath, recovered.Identity); err != nil {
		t.Fatal(err)
	}
	restored := openSeedTestServer(t, recovered)
	seed, err := restored.ReplicationSeed(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fresh := recovered
	fresh.StatePath = filepath.Join(t.TempDir(), "fresh.db")
	replica := openSeedTestServer(t, fresh)
	stale, _ := replica.ReplicationSeed(ctx)
	before, _ := restored.ReplicationDigest(ctx)
	if err = restored.Apply(ctx, 1, stale); err == nil {
		t.Fatal("stale JSON seed erased permanent retirement")
	}
	after, _ := restored.ReplicationDigest(ctx)
	if before != after {
		t.Fatal("refused seed changed retired identity store")
	}
	for _, server := range []*Server{restored, replica} {
		if err = server.Apply(ctx, 1, seed); err != nil {
			t.Fatal(err)
		}
		if _, err = server.Lookup(key.AccessKeyID, ""); err == nil {
			t.Fatal("replayed seed revived strict-recovery user")
		}
		if _, err = server.RotateKey(ctx, key.AccessKeyID); err == nil {
			t.Fatal("retired AK became rotatable after seed replay")
		}
		catalog, _ := server.Catalog(ctx)
		if len(catalog) != 2 || catalog[1].ID != policy.ID || catalog[1].QuotaBytes != 5678 {
			t.Fatal("recovered seed lost namespace policy")
		}
	}
	left, _ := restored.ReplicationDigest(ctx)
	right, _ := replica.ReplicationDigest(ctx)
	if left != right {
		t.Fatal("restored seed was not complete/deterministic")
	}
}

func TestQuorumBarrierPrecedesCurrentAdminAuthorization(t *testing.T) {
	cfg := adminConfig(t)
	var server *Server
	var once sync.Once
	cfg.Gate = func(ctx context.Context) error {
		once.Do(func() {
			record := server.snapshot.Load().credentials["admin-ak"]
			record.Info.Disabled, record.Info.Revision = true, record.Info.Revision+1
			payload, _ := encodeRecord(mutation{Version: storeVersion, Credentials: []credentialChange{{Expected: record.Info.Revision - 1, Record: record}}})
			if err := server.Apply(ctx, 1, payload); err != nil {
				t.Error(err)
			}
		})
		return nil
	}
	var err error
	server, err = NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(context.Background())
	request, _ := json.Marshal(NamespacePolicy{Name: "forbidden"})
	_, err = server.handle(context.Background(), cluster.Principal{AccessKeyID: "admin-ak", Roles: []string{"admin"}}, "namespace.create", request)
	if err == nil {
		t.Fatal("admin revoked by quorum catch-up retained management permission")
	}
	if len(server.snapshot.Load().namespaces) != 1 {
		t.Fatal("revoked admin changed catalog")
	}
}

func TestPhysicalReplicaKeysAreTransportOnlyAndSurviveCatalogRevocation(t *testing.T) {
	cfg := adminConfig(t)
	id := cluster.Identity{Principal: "auth-peer", SecretAccessKey: strings.Repeat("p", 32), Roles: []string{"meta"}}
	cfg.Identity.Identities["peer-ak"] = id
	cfg.ReplicaKeys = map[string]cluster.Identity{"peer-ak": id}
	cfg.Other = func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) { return struct{}{}, nil }
	server, endpoint := testServer(t, cfg)
	if err := server.DisableKey(context.Background(), "peer-ak"); err != nil {
		t.Fatal(err)
	}
	peer, err := cluster.DialRPC(context.Background(), endpoint.URL+ControlPath, cluster.RPCClientConfig{ClusterID: cfg.Identity.ClusterID, NodeID: NodeID, AccessKeyID: "peer-ak", SecretAccessKey: id.SecretAccessKey})
	if err != nil {
		t.Fatal("replication authentication depended on revocable user catalog", err)
	}
	defer peer.Close()
	if err = peer.Call(context.Background(), "authority.raft", struct{}{}, &struct{}{}); err != nil {
		t.Fatal(err)
	}
	if err = peer.Call(context.Background(), "identity.lookup", LookupRequest{AccessKeyID: "client-ak"}, &cluster.Identity{}); err == nil {
		t.Fatal("physical replica transport key queried user secrets")
	}
	if err = peer.Call(context.Background(), "token.issue", struct{}{}, &cluster.Credentials{}); err == nil {
		t.Fatal("physical replica transport key obtained signing authority")
	}
}
