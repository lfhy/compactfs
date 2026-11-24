package authority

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
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func hashicorpTestTransport(t *testing.T, id string) *hashicorpraft.SecureTransport {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "authority-marker-test-ca"},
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
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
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
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	fingerprint := sha256.Sum256(leafDER)
	return &hashicorpraft.SecureTransport{
		Certificate: cert, RootCAs: pool, ServerName: "127.0.0.1",
		PeerCertificates: map[string]string{id: hex.EncodeToString(fingerprint[:])},
	}
}

func hashicorpMarkerConfig(t *testing.T, directory string) Config {
	t.Helper()
	address := "127.0.0.1:23001"
	return Config{
		Directory: directory, ClusterID: "hashicorp-marker", NodeID: "authority-1",
		PeerNodeID: "raft:hashicorp-marker", Incarnation: "marker-generation", Epoch: 3,
		Role: Follower, Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		Hashicorp: &HashicorpConfig{
			GroupID: "hashicorp-marker-group", Generation: 2, Bind: address, Advertise: address,
			Members:   []hashicorpraft.Member{{ID: "authority-1", Address: address}},
			Transport: hashicorpTestTransport(t, "authority-1"),
		},
	}
}

func TestHashiCorpEngineMarkerRequiresPlayableConfig(t *testing.T) {
	root := t.TempDir()
	missing := hashicorpMarkerConfig(t, filepath.Join(root, "missing"))
	missing.Hashicorp = nil
	if _, err := Open(missing); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("missing runtime config err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(missing.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unplayable engine published a marker: %v", err)
	}

	mixed := hashicorpMarkerConfig(t, filepath.Join(root, "mixed"))
	mixed.Engine, mixed.Weighted = EngineWeightedRaft, true
	if _, err := Open(mixed); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("weighted engine with HashiCorp config err=%v, want ErrEngineIdentity", err)
	}
	unplayable := hashicorpMarkerConfig(t, filepath.Join(root, "unplayable"))
	unplayable.Hashicorp.Transport = &hashicorpraft.SecureTransport{}
	if _, err := Open(unplayable); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("unplayable TLS config err=%v, want ErrEngineIdentity", err)
	}
	if _, err := os.Stat(filepath.Join(unplayable.Directory, authorityEngineFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unplayable TLS config published a marker: %v", err)
	}

	directory := filepath.Join(root, "playable")
	cfg := hashicorpMarkerConfig(t, directory)
	first, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil || !exists || identity.Engine != EngineHashiCorpRaft || identity.EngineVersion != EngineVersionV1 {
		t.Fatalf("published HashiCorp marker=%+v exists=%t err=%v", identity, exists, err)
	}
	second, err := Open(cfg)
	if err != nil {
		t.Fatalf("reopen playable HashiCorp journal: %v", err)
	}
	if status := second.Status(); status.Consensus != string(EngineHashiCorpRaft) || status.Last != 0 {
		t.Fatalf("unexpected reopened status: %+v", status)
	}
	if err = second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHashiCorpEngineMarkerCannotBeClaimedWithoutRuntime(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	cfg := hashicorpMarkerConfig(t, directory)
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	withoutRuntime := cfg
	withoutRuntime.Hashicorp = nil
	if _, err := Open(withoutRuntime); !errors.Is(err, ErrEngineIdentity) {
		t.Fatalf("marker claimed without runtime err=%v, want ErrEngineIdentity", err)
	}
}

func TestHashiCorpAuthorityErrorClassification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		mapper func(error) error
		want   error
	}{
		{"proposal-timeout-indeterminate", context.DeadlineExceeded, mapHashicorpProposalError, ErrIndeterminate},
		{"proposal-committed-failure-indeterminate", hashicorpraft.ErrCommitted, mapHashicorpProposalError, ErrIndeterminate},
		{"proposal-not-leader", hashicorpraft.ErrNotLeader, mapHashicorpProposalError, ErrNotLeader},
		{"proposal-term-changed", hashicorpraft.ErrTermChanged, mapHashicorpProposalError, ErrNotLeader},
		{"leadership-timeout-not-leader", context.DeadlineExceeded, mapHashicorpLeadershipError, ErrNotLeader},
		{"leadership-lost-not-leader", hashicorpraft.ErrLeadershipLost, mapHashicorpLeadershipError, ErrNotLeader},
		{"leadership-closed", hashicorpraft.ErrClosed, mapHashicorpLeadershipError, ErrClosed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.mapper(tc.err); !errors.Is(err, tc.want) {
				t.Fatalf("mapped error %v does not contain %v", err, tc.want)
			}
		})
	}
}

func TestHashiCorpAuthorityUnstartedFailClosed(t *testing.T) {
	cfg := hashicorpMarkerConfig(t, filepath.Join(t.TempDir(), "authority"))
	a, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err = a.Transact(ctx, "domain", func(context.Context, uint64) ([]byte, error) { return []byte("x"), nil }); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp write err=%v, want ErrNotReady", err)
	}
	if err = a.Check(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp check err=%v, want ErrNotReady", err)
	}
	if err = a.CreateHashiCorpSnapshot(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unstarted HashiCorp snapshot err=%v, want ErrNotReady", err)
	}
}

func TestHashiCorpStartRejectsFreshConsensusForExistingAuthorityHistory(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "authority")
	a, err := Open(hashicorpMarkerConfig(t, directory))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err = a.Register("domain", func(context.Context, uint64, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	hooks, err := a.RaftFSMHooks()
	if err != nil {
		t.Fatal(err)
	}
	entry := Entry{Sequence: 1, Epoch: a.cfg.Epoch, Incarnation: a.cfg.Incarnation, Domain: "domain", Payload: []byte("value")}
	entry.Hash = entryHash(entry)
	data, err := EncodeCommand(entry)
	if err != nil {
		t.Fatal(err)
	}
	value := hooks.Apply(context.Background(), &raft.Log{Index: 1, Term: 1, Type: raft.LogCommand, Data: data})
	if applyErr, ok := value.(error); ok {
		t.Fatalf("seed history: %v", applyErr)
	}
	err = a.StartHashiCorpRaft(context.Background(), func(context.Context, Status) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "requires durable") {
		t.Fatalf("start with Authority history but no consensus state err=%v", err)
	}
	if _, statErr := os.Stat(filepath.Join(directory, hashicorpStateDirName, hashicorpEngineMarkerFileName)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed startup published HashiCorp state: %v", statErr)
	}
}
