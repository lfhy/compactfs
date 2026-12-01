package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"math/big"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raft"
)

// These are real opened Authority directories, including the engine marker and
// the legacy empty-ID compatibility path. No runtime starts in this test: a
// configured leader is still unready, and an opened follower still advertises
// an installed weighted capability. Neither case is a quorum admission proof.
func TestRegisterPlacementBatchCapabilityUsesOpenedConsensusIdentity(t *testing.T) {
	engines := []struct {
		name      string
		engine    cm.EngineID
		weighted  bool
		consensus string
		batch     bool
	}{
		{"weighted-legacy", "", true, string(cm.EngineWeightedRaft), true},
		{"weighted-explicit", cm.EngineWeightedRaft, true, string(cm.EngineWeightedRaft), true},
		{"paired-legacy", "", false, "", false},
		{"paired-explicit", cm.EnginePairedAuthority, false, "", false},
		{"hashicorp", cm.EngineHashiCorpRaft, false, string(cm.EngineHashiCorpRaft), false},
	}
	for _, engine := range engines {
		for _, role := range []cm.Role{cm.Leader, cm.Follower} {
			t.Run(engine.name+"/"+string(role), func(t *testing.T) {
				cfg := placementBatchRegistrationConfig(t, role)
				cfg.Engine, cfg.Weighted = engine.engine, engine.weighted
				if cfg.Engine != "" {
					cfg.EngineVersion = cm.EngineVersionV1
				}
				if cfg.Engine == cm.EngineHashiCorpRaft {
					// Open validates real local certificate/key/pins. The address
					// is configuration only; no listener or runtime is started.
					const address = "127.0.0.1:23791"
					cfg.Hashicorp = &cm.HashicorpConfig{
						GroupID: "placement-batch", Generation: 1,
						Bind: address, Advertise: address,
						Members:   []hashicorpraft.Member{{ID: cfg.NodeID, Address: address}},
						Transport: placementBatchRegistrationTLS(t, cfg.NodeID),
					}
				}
				a, root := openPlacementBatchRegistration(t, cfg)
				early, err := root.Scope("early")
				if err != nil {
					t.Fatal(err)
				}
				if root.SupportsPublishBatch() || root.SupportsPublishBatchWithProof() || early.SupportsPublishBatch() || early.SupportsPublishBatchWithProof() {
					t.Fatal("unregistered store advertised a batch committer")
				}
				if err := registerPlacement(a, root); err != nil {
					t.Fatal(err)
				}
				late, err := root.Scope("late")
				if err != nil {
					t.Fatal(err)
				}
				state := a.Status()
				expectedRole := role
				if engine.weighted {
					// Without a started runtime, weighted Status reports a
					// follower even when Open was configured with Role=Leader.
					expectedRole = cm.Follower
				}
				if state.Consensus != engine.consensus || state.Role != expectedRole || state.Ready || state.Active {
					t.Fatalf("unexpected opened identity/lifecycle: %+v", state)
				}
				for _, store := range []*clusterstore.Store{root, early, late} {
					if store.SupportsPublishBatch() != engine.batch || store.SupportsPublishBatchWithProof() != engine.batch {
						t.Fatalf("%q batch/proof capability=%v/%v, want %v/%v", store.NamespaceID(), store.SupportsPublishBatch(), store.SupportsPublishBatchWithProof(), engine.batch, engine.batch)
					}
					want := clusterstore.ErrPublishBatchUnsupported
					if engine.batch {
						want = cm.ErrNotReady
					}
					assertPlacementBatchRegistrationAdmission(t, a, store, want)
				}
				// Both scopes are borrowers, including the one opened before
				// registration. Closing either must leave the root DB usable.
				for _, scope := range []*clusterstore.Store{early, late} {
					if err := scope.Close(); err != nil {
						t.Fatal(err)
					}
					if seq, err := root.AppliedSequence(t.Context()); err != nil || seq != 0 {
						t.Fatalf("borrowed Close closed or changed root: sequence=%d err=%v", seq, err)
					}
				}
				if root.SupportsPublishBatch() != engine.batch || root.SupportsPublishBatchWithProof() != engine.batch {
					t.Fatal("borrowed Close changed shared batch/proof capability")
				}
			})
		}
	}
}

// A real elected leader can be Ready while its activation hook still owns the
// admission boundary. Capability must survive that transition without allowing
// publication to bypass activation or RF3 placement readiness.
func TestRegisterPlacementBatchCapabilityDoesNotAdmitInactiveWeightedLeader(t *testing.T) {
	cfg := placementBatchRegistrationConfig(t, cm.Follower)
	a, root := openPlacementBatchRegistration(t, cfg)
	early, err := root.Scope("early")
	if err != nil {
		t.Fatal(err)
	}
	if err := registerPlacement(a, root); err != nil {
		t.Fatal(err)
	}
	late, err := root.Scope("late")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	entered, release := make(chan struct{}), make(chan struct{})
	var enteredOnce sync.Once
	if err := a.StartWeightedRaft(ctx, raft.Config{
		ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Bootstrap: true,
		Members:         []raft.Member{{ID: cfg.NodeID, Weight: 1, Priority: 1}},
		ElectionTimeout: 60 * time.Millisecond, HeartbeatInterval: 10 * time.Millisecond,
		RPCTimeout: 100 * time.Millisecond,
	}, func(call context.Context, _ cm.Status) error {
		enteredOnce.Do(func() { close(entered) })
		select {
		case <-release:
			return nil
		case <-call.Done():
			return call.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	state := a.Status()
	if state.Role != cm.Leader || !state.Ready || state.Active {
		t.Fatalf("activation hook did not retain an inactive elected leader: %+v", state)
	}
	for _, store := range []*clusterstore.Store{root, early, late} {
		if !store.SupportsPublishBatch() || !store.SupportsPublishBatchWithProof() {
			t.Fatalf("%q lost immutable weighted capability during activation", store.NamespaceID())
		}
		assertPlacementBatchRegistrationAdmission(t, a, store, cm.ErrNotLeader)
	}
	close(release)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	for _, store := range []*clusterstore.Store{root, early, late} {
		if !store.SupportsPublishBatch() || !store.SupportsPublishBatchWithProof() || !errors.Is(store.Ready(), clusterstore.ErrInsufficientNodes) {
			t.Fatal("installed capability was confused with RF3 placement readiness")
		}
	}
}

func placementBatchRegistrationConfig(t *testing.T, role cm.Role) cm.Config {
	t.Helper()
	return cm.Config{
		Directory: filepath.Join(t.TempDir(), "authority"), ClusterID: "placement-batch",
		NodeID: "meta-1", PeerNodeID: "raft:placement-batch", Incarnation: "generation-1",
		Epoch: 1, Role: role, Weighted: true, ReplicationTimeout: 5 * time.Second,
	}
}

func openPlacementBatchRegistration(t *testing.T, cfg cm.Config) (*cm.Authority, *clusterstore.Store) {
	t.Helper()
	a, err := cm.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var client *clusterdata.Client
	var store *clusterstore.Store
	// Stop/join Authority before closing its borrowed native domain or Client.
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if store != nil {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		}
		if client != nil {
			client.Close()
		}
	})
	client, err = clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	store, err = clusterstore.Open(clusterstore.Config{
		Path: filepath.Join(t.TempDir(), "placement.db"), Client: client,
		Nodes: func() []clusterstore.Member { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	return a, store
}

func assertPlacementBatchRegistrationAdmission(t *testing.T, a *cm.Authority, store *clusterstore.Store, want error) {
	t.Helper()
	// This scope-valid sentinel reaches the real installed callback but has no
	// upload or reservation. An unstarted/inactive Authority must reject before
	// invoking the placement planner; it must never consume an application seq.
	raw := []byte("unready publication sentinel")
	d, err := clusterdata.NewDescriptor(chunk.Hash(raw), int64(len(raw)), "raw", raw)
	if err != nil {
		t.Fatal(err)
	}
	d.NamespaceID = store.NamespaceID()
	publication := clusterstore.Publication{Prepared: clusterstore.Prepared{
		Key: "unready-probe", Expires: time.Now().Add(time.Minute),
		Record: clusterstore.Record{Version: 1, Descriptor: d},
	}}
	before := a.Status()
	results, err := store.PublishBatch(t.Context(), []clusterstore.Publication{publication})
	if !errors.Is(err, want) || errors.Is(err, cm.ErrIndeterminate) || results != nil {
		t.Fatalf("static capability bypassed admission: results=%v err=%v want=%v", results, err, want)
	}
	after := a.Status()
	if after.Last != before.Last || after.Committed != before.Committed || after.Applied != before.Applied || after.HeadHash != before.HeadHash {
		t.Fatalf("rejected publication changed Authority journal: before=%+v after=%+v", before, after)
	}
	if seq, err := store.AppliedSequence(t.Context()); err != nil || seq != 0 {
		t.Fatalf("rejected publication changed native marker: sequence=%d err=%v", seq, err)
	}
}

func placementBatchRegistrationTLS(t *testing.T, id string) *hashicorpraft.SecureTransport {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "placement-batch-test-ca"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: id},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	fingerprint := sha256.Sum256(leafDER)
	return &hashicorpraft.SecureTransport{
		Certificate: tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: leafKey},
		RootCAs:     pool, ServerName: "127.0.0.1",
		PeerCertificates: map[string]string{id: hex.EncodeToString(fingerprint[:])},
	}
}
