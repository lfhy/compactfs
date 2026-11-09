package clusterauth

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	bolt "go.etcd.io/bbolt"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{StatePath: filepath.Join(t.TempDir(), "authority.db"), Identity: cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "auth-test", NodeID: NodeID, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1", Incarnation: "generation-one", AuthEpoch: 1,
		Identities: map[string]cluster.Identity{
			"meta-ak":   {Principal: "meta-a", SecretAccessKey: strings.Repeat("m", 32), Roles: []string{"meta"}},
			"client-ak": {Principal: "writer", SecretAccessKey: strings.Repeat("c", 32), Roles: []string{"client"}},
			"old-ak":    {Principal: "expired", SecretAccessKey: strings.Repeat("e", 32), Roles: []string{"client"}, Expires: time.Now().Add(-time.Hour)},
		},
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}}
}

func testClient(t *testing.T, cfg Config, endpoint, key string) *Client {
	t.Helper()
	identity := cfg.Identity.Identities[key]
	c, err := NewClient(ClientConfig{Endpoint: endpoint, Epoch: cfg.Identity.AuthEpoch, Incarnation: cfg.Identity.Incarnation, Timeout: time.Second, RPC: cluster.RPCClientConfig{ClusterID: cfg.Identity.ClusterID, NodeID: cfg.Identity.MetaNodeID, AccessKeyID: key, SecretAccessKey: identity.SecretAccessKey}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func testGrant() cluster.Grant {
	return cluster.Grant{TargetNodeID: "data-1", StorageIncarnation: "disk-one", Operation: "write", PlanID: "metadata-plan", UploadID: "metadata-plan", AttemptID: "upload-attempt", Objects: []cluster.ObjectScope{{ID: "object", Size: 6, Hash: strings.Repeat("0", 32)}}, Expires: time.Now().Add(time.Minute)}
}

func testServer(t *testing.T, cfg Config) (*Server, *httptest.Server) {
	t.Helper()
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	h := httptest.NewServer(s)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Error(err)
		}
		h.Close()
	})
	return s, h
}

func TestExternalAuthLookupAndScopedIssueOverRPC(t *testing.T) {
	cfg := testConfig(t)
	_, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	identity, err := c.Lookup("client-ak", "")
	if err != nil || identity.Principal != "writer" || identity.SecretAccessKey != cfg.Identity.Identities["client-ak"].SecretAccessKey || len(identity.Roles) != 1 || identity.Roles[0] != "client" {
		t.Fatalf("remote lookup: %+v %v", identity, err)
	}
	for _, key := range []string{"missing-ak", "old-ak"} {
		if _, err := c.Lookup(key, ""); err == nil {
			t.Fatalf("unknown/expired identity accepted: %s", key)
		}
	}
	if _, err := c.Lookup("client-ak", "temporary-token"); err == nil {
		t.Fatal("temporary token downgraded into offline identity lookup")
	}
	grant := testGrant()
	credentials, err := c.Issue(context.Background(), "writer", grant)
	if err != nil {
		t.Fatal(err)
	}
	validator, err := cfg.Identity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPut, "http://data/v1/data/object", nil)
	if err := cluster.SignRequest(request, credentials, cluster.RequestScope{TargetNodeID: "data-1", Operation: "write", Object: grant.Objects[0], RequestID: "actual-upload"}); err != nil {
		t.Fatal(err)
	}
	verified, err := validator.VerifyRequest(request, "data-1", "write", grant.Objects[0])
	if err != nil || verified.Claims.Principal != "writer" || verified.Claims.Grant.UploadID != grant.UploadID || verified.Claims.Grant.StorageIncarnation != grant.StorageIncarnation {
		t.Fatalf("Data cannot validate externally signed ticket: %+v %v", verified, err)
	}
	if _, err := validator.VerifyRequest(request, "data-1", "read", grant.Objects[0]); err == nil {
		t.Fatal("write STS permitted an unapproved read")
	}
}

func TestAuthRejectsUnknownIdentityVersionBeforeOpeningState(t *testing.T) {
	cfg := testConfig(t)
	cfg.Identity.Version++
	if server, err := NewServer(cfg); err == nil {
		_ = server.Close(context.Background())
		t.Fatal("unknown identity version accepted")
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid identity created authority state: %v", err)
	}
}

func TestClientsCannotLookupIdentitiesOrSignTheirOwnGrants(t *testing.T) {
	cfg := testConfig(t)
	_, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL+ControlPath, "client-ak")
	if _, err := c.Lookup("meta-ak", ""); err == nil {
		t.Fatal("client obtained metadata service secret")
	}
	if _, err := c.Issue(context.Background(), "writer", testGrant()); err == nil {
		t.Fatal("client bypassed metadata grant authorization")
	}
}

func TestGenerationMustMatchAndExplicitRestartCannotRollback(t *testing.T) {
	cfg := testConfig(t)
	s, h := testServer(t, cfg)
	old := testClient(t, cfg, h.URL, "meta-ak")
	if _, err := old.Issue(context.Background(), "writer", testGrant()); err != nil {
		t.Fatal(err)
	}
	if other, err := NewServer(cfg); err == nil {
		_ = other.Close(context.Background())
		t.Fatal("two Auth processes acquired the same authority state")
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	h.Close()
	next := cfg
	next.Identity.AuthEpoch = 2
	next.Identity.Incarnation = "generation-two"
	s2, h2 := testServer(t, next)
	stale := testClient(t, cfg, h2.URL, "meta-ak")
	if _, err := stale.Issue(context.Background(), "writer", testGrant()); err == nil {
		t.Fatal("old Meta generation was silently upgraded by Auth")
	}
	current := testClient(t, next, h2.URL, "meta-ak")
	issued, err := current.Issue(context.Background(), "writer", testGrant())
	if err != nil {
		t.Fatal(err)
	}
	validator, err := next.Identity.Authority()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := validator.VerifyCredentials(issued.AccessKeyID, issued.SecurityToken, "data-1"); err != nil {
		t.Fatal(err)
	}
	_ = current.Close()
	_ = stale.Close()
	if err := s2.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	h2.Close()
	for name, invalid := range map[string]Config{"old-config": cfg, "same-epoch-other-incarnation": next, "other-cluster": next} {
		switch name {
		case "same-epoch-other-incarnation":
			invalid.Identity.Incarnation = "a-fork"
		case "other-cluster":
			invalid.Identity.ClusterID = "another-cluster"
		}
		if restored, err := NewServer(invalid); err == nil {
			_ = restored.Close(context.Background())
			t.Fatalf("invalid authority state accepted: %s", name)
		}
	}
}

func TestAuthDoesNotRewriteAnExistingUnrelatedDatabase(t *testing.T) {
	cfg := testConfig(t)
	db, err := bolt.Open(cfg.StatePath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucket([]byte("namespace")); return err }); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	if s, err := NewServer(cfg); err == nil {
		_ = s.Close(context.Background())
		t.Fatal("an unrelated database became Auth state")
	}
	db, err = bolt.Open(cfg.StatePath, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("authority")) != nil || tx.Bucket([]byte("namespace")) == nil {
			t.Fatal("failed Auth initialization modified the unrelated database")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentCallsCancellationAndClientClose(t *testing.T) {
	cfg := testConfig(t)
	_, h := testServer(t, cfg)
	c := testClient(t, cfg, h.URL, "meta-ak")
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.Lookup("client-ak", ""); err != nil {
				t.Error(err)
			}
			if _, err := c.Issue(context.Background(), "writer", testGrant()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Issue(ctx, "writer", testGrant()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled token issue: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Lookup("client-ak", ""); err == nil {
		t.Fatal("closed Auth client reused a connection")
	}
}

func TestClientCloseCancelsAnOutstandingHandshake(t *testing.T) {
	cfg := testConfig(t)
	started := make(chan struct{})
	release := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer h.Close()
	defer close(release)
	c := testClient(t, cfg, h.URL, "meta-ak")
	done := make(chan error, 1)
	go func() { _, err := c.Lookup("client-ak", ""); done <- err }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("Auth dial did not reach the test server")
	}
	closed := make(chan struct{})
	go func() { _ = c.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Close did not cancel the pending Auth handshake")
	}
	if err := <-done; err == nil {
		t.Fatal("canceled Auth handshake returned an identity")
	}
}

func TestClientReconnectsOnNextCallWithoutReplayingIssue(t *testing.T) {
	cfg := testConfig(t)
	s, err := NewServer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: s}
	defer server.Close()
	go server.Serve(listener)
	c := testClient(t, cfg, "http://"+listener.Addr().String(), "meta-ak")
	if _, err := c.Issue(context.Background(), "writer", testGrant()); err != nil {
		t.Fatal(err)
	}
	// Closing the transport aborts this connection only; the next user call
	// establishes a new one. The client has no retry loop around token.issue.
	c.mu.Lock()
	rpc := c.rpc
	c.mu.Unlock()
	if err := rpc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Lookup("client-ak", ""); err != nil {
		t.Fatal("Auth client did not reconnect for the next call", err)
	}
}
