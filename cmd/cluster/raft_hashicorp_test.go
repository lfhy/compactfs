package clusterruntime

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthorityConfigCheckedLoadsHashicorpMTLS(t *testing.T) {
	root := t.TempDir()
	certPath, keyPath, fingerprint := writeHashicorpCertificate(t, root)
	caPath := filepath.Join(root, "ca.pem")
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caPath, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := cluster.Config{
		ClusterID: "cluster", ReplicaID: "meta-a", Incarnation: "one", AuthEpoch: 9,
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-group", Generation: 2, Engine: "hashicorp-raft",
			Members: []cluster.ConsensusMember{{ID: "meta-a", Endpoint: "https://127.0.0.1:7410", Weight: 1, Priority: 1}},
			Hashicorp: &cluster.HashicorpConsensusConfig{
				GroupID: "meta-group", Generation: 2, Bind: "127.0.0.1:17410", Advertise: "127.0.0.1:17410",
				Members: []cluster.HashicorpConsensusMember{{ID: "meta-a", Address: "127.0.0.1:17410"}},
				CAFile:  caPath, CertificateFile: certPath, PrivateKeyFile: keyPath, ServerName: "meta-a",
				PeerCertificates: map[string]string{"meta-a": fingerprint},
			},
		},
	}
	assembled, err := AuthorityConfigChecked(cfg, filepath.Join(root, "authority"))
	if err != nil {
		t.Fatalf("assemble HashiCorp Authority config: %v", err)
	}
	if assembled.Engine != cm.EngineHashiCorpRaft || assembled.Weighted || assembled.Hashicorp == nil {
		t.Fatalf("assembled engine=%q weighted=%t hashicorp=%v", assembled.Engine, assembled.Weighted, assembled.Hashicorp != nil)
	}
	h := assembled.Hashicorp
	if h.GroupID != "meta-group" || h.Generation != 2 || len(h.Members) != 1 || h.Members[0].ID != "meta-a" {
		t.Fatalf("assembled HashiCorp identity: %+v", h)
	}
	if err := h.Transport.Validate(cfg.ReplicaID, h.Members); err != nil {
		t.Fatalf("assembled mutual TLS transport rejected: %v", err)
	}
}

func TestAuthorityConfigCheckedRejectsMissingHashicorpTLSBeforeOpen(t *testing.T) {
	cfg := cluster.Config{
		ClusterID: "cluster", ReplicaID: "meta-a", Incarnation: "one",
		Consensus: &cluster.ConsensusConfig{Engine: "hashicorp-raft", GroupID: "meta-group", Generation: 1,
			Hashicorp: &cluster.HashicorpConsensusConfig{GroupID: "meta-group", Generation: 1, Bind: "127.0.0.1:17410", Advertise: "127.0.0.1:17410", CAFile: "/missing/ca.pem", CertificateFile: "/missing/cert.pem", PrivateKeyFile: "/missing/key.pem", ServerName: "meta-a", Members: []cluster.HashicorpConsensusMember{{ID: "meta-a", Address: "127.0.0.1:17410"}}, PeerCertificates: map[string]string{"meta-a": strings.Repeat("a", 64)}},
		},
	}
	_, err := AuthorityConfigChecked(cfg, filepath.Join(t.TempDir(), "authority"))
	if err == nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing TLS material error=%v, want os.ErrNotExist", err)
	}
}

func writeHashicorpCertificate(t *testing.T, root string) (certPath, keyPath, fingerprint string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "meta-a"},
		DNSNames:  []string{"meta-a"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true, IsCA: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPath = filepath.Join(root, "meta-a.pem")
	keyPath = filepath.Join(root, "meta-a.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	privateDER := x509.MarshalPKCS1PrivateKey(key)
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: privateDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return certPath, keyPath, hex.EncodeToString(sum[:])
}
