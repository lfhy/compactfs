package replica

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func namespaceStartupHashiCorpTransport(t *testing.T, id string) *hashicorpraft.SecureTransport {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "native-startup-replay-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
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
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, ca, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certificate, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	digest := sha256.Sum256(leafDER)
	return &hashicorpraft.SecureTransport{
		Certificate: certificate, RootCAs: pool, ServerName: "127.0.0.1",
		PeerCertificates: map[string]string{id: hex.EncodeToString(digest[:])},
	}
}

type namespaceStartupHashiCorpNode struct {
	authority *clustermeta.Authority
	engine    *Engine
	store     *placement.Store
	client    *clusterdata.Client
	leases    *writerlease.Manager
	closed    bool
}

func (n *namespaceStartupHashiCorpNode) close(t *testing.T) {
	t.Helper()
	if n.closed {
		return
	}
	n.closed = true
	// Consensus owns callbacks borrowing both native stores; join it first.
	if err := n.authority.Close(); err != nil {
		t.Errorf("close HashiCorp Authority: %v", err)
	}
	if err := n.engine.Close(); err != nil {
		t.Errorf("close namespace: %v", err)
	}
	if err := n.store.Close(); err != nil {
		t.Errorf("close placement: %v", err)
	}
	n.client.Close()
}

func openNamespaceStartupHashiCorpNode(t *testing.T, cfg clustermeta.Config, root, kind string) *namespaceStartupHashiCorpNode {
	t.Helper()
	a, err := clustermeta.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	base, err := meta.Open(meta.Options{Path: filepath.Join(root, "namespace.db"), Engine: kind, SyncPolicy: meta.SyncAlways})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	engine, err := NewEngine(base, a, "namespace")
	if err != nil {
		_ = base.Close()
		_ = a.Close()
		t.Fatal(err)
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{})
	if err != nil {
		_ = a.Close()
		_ = engine.Close()
		t.Fatal(err)
	}
	store, err := placement.Open(placement.Config{Path: filepath.Join(root, "placement.db"), Client: client, Nodes: func() []placement.Member { return nil }})
	if err != nil {
		_ = a.Close()
		_ = engine.Close()
		client.Close()
		t.Fatal(err)
	}
	node := &namespaceStartupHashiCorpNode{authority: a, engine: engine, store: store, client: client}
	t.Cleanup(func() { node.close(t) })
	if err = a.RegisterNativeBatch(placement.SnapshotDomain, store.Apply, store.ApplyBatch); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark(placement.SnapshotDomain, store.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	store.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := a.Transact(ctx, placement.SnapshotDomain, prepare)
		return err
	})
	participant, err := placement.NewSnapshotParticipant(placement.SnapshotParticipantConfig{
		Store: store, StorageIdentity: store.StorageIdentity(), Limits: placement.SnapshotLimits{
			MaxBytes: clustermeta.MaxSnapshotBytes, MaxRecords: 1_000_000, MaxObjectBytes: clusterdata.DefaultMaxObjectBytes,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterSnapshotParticipant(placement.SnapshotDomain, participant.Callbacks()); err != nil {
		t.Fatal(err)
	}
	node.leases, err = writerlease.New(a, 128)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func captureNamespaceStartupHashiCorpImage(t *testing.T, ctx context.Context, a *clustermeta.Authority) clustermeta.AuthoritySnapshotImage {
	t.Helper()
	payload, err := a.CaptureAuthoritySnapshotImage(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := clustermeta.DecodeAuthoritySnapshotImage(payload)
	if err != nil {
		t.Fatal(err)
	}
	return image
}

func assertNamespaceStartupHashiCorpSameCut(t *testing.T, want, got clustermeta.AuthoritySnapshotImage) {
	t.Helper()
	if got.ClusterID != want.ClusterID || got.SourceNodeID != want.SourceNodeID || got.SourceIncarnation != want.SourceIncarnation || got.SourceEpoch != want.SourceEpoch ||
		got.Last != want.Last || got.Committed != want.Committed || got.Applied != want.Applied || got.HeadHash != want.HeadHash ||
		!reflect.DeepEqual(got.DomainApplied, want.DomainApplied) || !reflect.DeepEqual(got.Journal, want.Journal) {
		t.Fatalf("cold restart changed the complete journal/application cut: want last=%d head=%s domains=%v; got last=%d head=%s domains=%v", want.Last, want.HeadHash, want.DomainApplied, got.Last, got.HeadHash, got.DomainApplied)
	}
}

func namespaceStartupHashiCorpDomain(t *testing.T, image clustermeta.AuthoritySnapshotImage, name string) clustermeta.SnapshotDomain {
	t.Helper()
	for _, domain := range image.Domains {
		if domain.Domain == name {
			return domain
		}
	}
	t.Fatalf("actual snapshot omitted domain %s", name)
	return clustermeta.SnapshotDomain{}
}

// This is an actual single-voter upstream HashiCorp Raft startup/snapshot/tail
// regression, not a product serving, network-quorum or migration qualification.
// No runtime activation, replaying state, snapshot bytes or native cut is faked.
func TestNamespaceSnapshotStartupReplayHashiCorpColdOpenThreeDomains(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()
			root := t.TempDir()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			address := listener.Addr().String()
			transport := namespaceStartupHashiCorpTransport(t, "meta")
			transport.Listen = func(network, bind string) (net.Listener, error) {
				if network != "tcp" || bind != address {
					return nil, fmt.Errorf("unexpected transport listen %s %s", network, bind)
				}
				return listener, nil
			}
			cfg := clustermeta.Config{
				Directory: filepath.Join(root, "authority"), ClusterID: "native-startup-hashicorp", NodeID: "meta",
				PeerNodeID: "raft:native-startup-hashicorp", Incarnation: "native-generation", Epoch: 3,
				Role: clustermeta.Follower, Engine: clustermeta.EngineHashiCorpRaft, EngineVersion: clustermeta.EngineVersionV1,
				ReplicationTimeout: 3 * time.Second,
				Hashicorp: &clustermeta.HashicorpConfig{
					GroupID: "native-startup-hashicorp-group", Generation: 1, Bind: address, Advertise: address,
					Members: []hashicorpraft.Member{{ID: "meta", Address: address}}, Transport: transport,
					Heartbeat: 100 * time.Millisecond, Election: 100 * time.Millisecond, LeaderLease: 50 * time.Millisecond,
					SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: 1024, RetainSnapshots: 2,
				},
			}
			first := openNamespaceStartupHashiCorpNode(t, cfg, root, kind)
			activate := func(context.Context, clustermeta.Status) error { return nil }
			if err = first.authority.StartHashiCorpRaft(ctx, activate); err != nil {
				t.Fatal(err)
			}
			waitNamespaceSnapshotNode(t, ctx, first.authority)
			volume, err := fsformat.New(64 << 10)
			if err != nil {
				t.Fatal(err)
			}
			namespace, err := meta.OpenNamespace(ctx, first.engine)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = meta.EnsureFormat(ctx, first.engine, volume); err != nil {
				t.Fatal(err)
			}
			beforeFile, err := namespace.Create(ctx, 1, "before-snapshot", meta.KindFile, 0o600, 1, 1)
			if err != nil {
				t.Fatal(err)
			}
			if err = first.store.BindAuthorityIdentity(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = first.leases.FenceAll(ctx, "before snapshot"); err != nil {
				t.Fatal(err)
			}
			beforeToken, err := first.leases.Acquire(ctx, writerlease.Request{
				FileID: beforeFile.Inode, WriterID: "before-writer", SessionID: "before-session", HandleID: "before-handle", Start: 0, End: 4096, TTL: 3 * time.Minute,
			})
			if err != nil {
				t.Fatal(err)
			}
			baseImage := captureNamespaceStartupHashiCorpImage(t, ctx, first.authority)
			if err = first.authority.CreateHashiCorpSnapshot(ctx); err != nil {
				t.Fatal(err)
			}
			snapshotRoot := filepath.Join(cfg.Directory, "hashicorp", "snapshots", "snapshots")
			snapshots, err := os.ReadDir(snapshotRoot)
			if err != nil || len(snapshots) != 1 || !snapshots[0].IsDir() {
				t.Fatalf("expected one real persisted snapshot: entries=%v err=%v", snapshots, err)
			}
			snapshotState := filepath.Join(snapshotRoot, snapshots[0].Name(), "state.bin")
			originalSnapshot, err := os.ReadFile(snapshotState)
			if err != nil {
				t.Fatal(err)
			}
			tailFile, err := namespace.Create(ctx, 1, "after-snapshot", meta.KindFile, 0o640, 2, 3)
			if err != nil {
				t.Fatal(err)
			}
			if err = first.store.BindAuthorityIdentity(ctx); err != nil {
				t.Fatal(err)
			}
			tailToken, err := first.leases.Acquire(ctx, writerlease.Request{
				FileID: tailFile.Inode, WriterID: "tail-writer", SessionID: "tail-session", HandleID: "tail-handle", Start: 4096, End: 8192, TTL: 3 * time.Minute,
			})
			if err != nil {
				t.Fatal(err)
			}
			beforeRestart := captureNamespaceStartupHashiCorpImage(t, ctx, first.authority)
			beforeLeases := first.leases.SnapshotState()
			beforeNative, err := first.engine.currentSnapshotFingerprint(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, domain := range []string{"namespace", placement.SnapshotDomain, writerlease.Domain} {
				if beforeRestart.DomainApplied[domain] <= baseImage.DomainApplied[domain] {
					t.Fatalf("domain %s did not actually advance beyond snapshot: %d <= %d", domain, beforeRestart.DomainApplied[domain], baseImage.DomainApplied[domain])
				}
			}
			identity := first.store.StorageIdentity()
			first.close(t)
			listener, err = net.Listen("tcp", address)
			if err != nil {
				t.Fatalf("closed runtime did not release Raft port: %v", err)
			}
			reopened := openNamespaceStartupHashiCorpNode(t, cfg, root, kind)
			if reopened.engine.restoreReceipt != nil || reopened.leases.SnapshotState().Applied != 0 {
				t.Fatal("cold startup inherited a process receipt or writerlease RAM")
			}
			if err = reopened.authority.StartHashiCorpRaft(ctx, activate); err != nil {
				t.Fatalf("cold start of actual snapshot plus advanced native tail: %v", err)
			}
			status := waitNamespaceSnapshotNode(t, ctx, reopened.authority)
			if !status.Active || status.Role != clustermeta.Leader || reopened.engine.restoreReceipt == nil ||
				reopened.engine.restoreReceipt.applied != baseImage.DomainApplied["namespace"] || reopened.engine.restoreReceipt.highWatermark != beforeRestart.DomainApplied["namespace"] {
				t.Fatalf("cold start did not execute the scoped native receipt path: status=%+v receipt=%+v", status, reopened.engine.restoreReceipt)
			}
			afterRestart := captureNamespaceStartupHashiCorpImage(t, ctx, reopened.authority)
			assertNamespaceStartupHashiCorpSameCut(t, beforeRestart, afterRestart)
			afterNative, err := reopened.engine.currentSnapshotFingerprint(ctx)
			if err != nil || afterNative != beforeNative {
				t.Fatalf("cold startup changed full namespace contents: before=%+v after=%+v err=%v", beforeNative, afterNative, err)
			}
			if got := reopened.leases.SnapshotState(); !reflect.DeepEqual(got, beforeLeases) {
				t.Fatalf("cold startup did not preserve complete WAL-only state: before=%+v after=%+v", beforeLeases, got)
			}
			for _, token := range []writerlease.Record{beforeToken, tailToken} {
				if err = reopened.leases.Validate(ctx, token); err != nil {
					t.Fatalf("cold startup lost live pre-restart token: %v", err)
				}
			}
			if reopened.store.StorageIdentity() != identity {
				t.Fatal("cold startup changed independently recorded placement identity")
			}
			domain := namespaceStartupHashiCorpDomain(t, afterRestart, placement.SnapshotDomain)
			original := namespaceStartupHashiCorpDomain(t, beforeRestart, placement.SnapshotDomain)
			path := filepath.Join(t.TempDir(), "placement-after.db")
			if err = os.WriteFile(path, domain.Payload, 0o600); err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(original.Payload)
			if _, err = placement.VerifySnapshotRebase(ctx, original.Payload, path, placement.SnapshotExpectation{
				AppliedSequence: original.Applied, StorageIdentity: identity, SourceStorageIdentity: identity,
				Bytes: int64(len(original.Payload)), SHA256: hex.EncodeToString(digest[:]),
			}, placement.SnapshotLimits{MaxBytes: clustermeta.MaxSnapshotBytes, MaxRecords: 1_000_000, MaxObjectBytes: clusterdata.DefaultMaxObjectBytes}); err != nil {
				t.Fatalf("complete placement contents changed on cold startup: %v", err)
			}
			if got, readErr := os.ReadFile(snapshotState); readErr != nil || !bytes.Equal(got, originalSnapshot) {
				t.Fatalf("cold startup replaced the original older snapshot: %v", readErr)
			}
			recoveredNamespace, err := meta.OpenNamespace(ctx, reopened.engine)
			if err != nil {
				t.Fatal(err)
			}
			for _, want := range []meta.Entry{beforeFile, tailFile} {
				got, lookupErr := recoveredNamespace.Lookup(1, want.Name)
				if lookupErr != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("cold namespace lookup %s: got=%+v want=%+v err=%v", want.Name, got, want, lookupErr)
				}
			}
			newFile, err := recoveredNamespace.Create(ctx, 1, "after-cold-open", meta.KindFile, 0o600, 4, 5)
			if err != nil {
				t.Fatal(err)
			}
			if err = reopened.store.BindAuthorityIdentity(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err = reopened.leases.Acquire(ctx, writerlease.Request{
				FileID: newFile.Inode, WriterID: "new-writer", SessionID: "new-session", HandleID: "new-handle", Start: 0, End: 4096, TTL: 3 * time.Minute,
			}); err != nil {
				t.Fatal(err)
			}
			newImage := captureNamespaceStartupHashiCorpImage(t, ctx, reopened.authority)
			if newImage.Last <= beforeRestart.Last || newImage.HeadHash == beforeRestart.HeadHash {
				t.Fatal("cold runtime could not extend the original journal")
			}
			for _, domain := range []string{"namespace", placement.SnapshotDomain, writerlease.Domain} {
				if newImage.DomainApplied[domain] <= beforeRestart.DomainApplied[domain] {
					t.Fatalf("new commit did not advance domain %s", domain)
				}
			}
			reopened.close(t)
			probe, err := net.Listen("tcp", address)
			if err != nil {
				t.Fatal(err)
			}
			if err = probe.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
			t.Logf("actual %s HashiCorp cold replay: snapshot=%d durable-tail=%d reopened=%d next=%d domains=%v", kind, baseImage.Last, beforeRestart.Last, afterRestart.Last, newImage.Last, afterRestart.DomainApplied)
		})
	}
}
