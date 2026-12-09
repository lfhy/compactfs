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
	"github.com/lfhy/compactfs/utils/hashicorpraft"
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
	if assembled.PeerNodeID != "raft:meta-group" {
		t.Fatalf("legacy HashiCorp peer identity=%q", assembled.PeerNodeID)
	}
	if err := h.Transport.Validate(cfg.ReplicaID, h.Members); err != nil {
		t.Fatalf("assembled mutual TLS transport rejected: %v", err)
	}
}

func TestAuthorityConfigCheckedUsesVersionedTargetPeerNodeID(t *testing.T) {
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
	authorityDir := filepath.Join(root, "authority")
	seed, err := cm.Open(cm.Config{Directory: authorityDir, ClusterID: "cluster", NodeID: "meta-a", PeerNodeID: "legacy-peer", Incarnation: "one", Epoch: 9, Role: cm.Leader})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(authorityDir, cm.EngineHashiCorpRaft, time.Date(2026, 11, 28, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, "cluster", "meta-group", 2, 9, []cm.HashiCorpTargetMember{{
		NodeID: "meta-a", Address: "127.0.0.1:17410", PeerNodeID: "raft:meta-a", Incarnation: "one", Epoch: 9, CertificateFingerprint: fingerprint,
	}}, time.Date(2026, 11, 28, 1, 2, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(authorityDir), target); err != nil {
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
	assembled, err := AuthorityConfigChecked(cfg, authorityDir)
	if err != nil {
		t.Fatalf("assemble target HashiCorp Authority config: %v", err)
	}
	if assembled.PeerNodeID != "raft:meta-a" {
		t.Fatalf("target PeerNodeID=%q, want manifest identity", assembled.PeerNodeID)
	}
}

func TestAuthorityConfigCheckedUsesEffectivePlanForAddedMigratedVoter(t *testing.T) {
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
	authorityDir := filepath.Join(root, "authority")
	seed, err := cm.Open(cm.Config{Directory: authorityDir, ClusterID: "cluster", NodeID: "meta-1", PeerNodeID: "legacy-peer", Incarnation: "one", Epoch: 9, Role: cm.Leader})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(authorityDir, cm.EngineHashiCorpRaft, time.Date(2026, 12, 9, 1, 2, 3, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	var targetMembers []cm.HashiCorpTargetMember
	bootstrap := []hashicorpraft.Member{{ID: "meta-1", Address: "127.0.0.1:17410"}, {ID: "meta-2", Address: "127.0.0.1:17411"}, {ID: "meta-3", Address: "127.0.0.1:17412"}}
	for i, member := range bootstrap {
		targetMembers = append(targetMembers, cm.HashiCorpTargetMember{
			NodeID: member.ID, Address: member.Address, PeerNodeID: "raft:" + member.ID,
			Incarnation: "one", Epoch: 9, CertificateFingerprint: fingerprint,
		})
		_ = i
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, "cluster", "meta-group", 2, 9, targetMembers, time.Date(2026, 12, 9, 1, 2, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(authorityDir), target); err != nil {
		t.Fatal(err)
	}
	pins := map[string]string{"meta-1": fingerprint, "meta-2": fingerprint, "meta-3": fingerprint, "meta-4": fingerprint}
	revision1 := make([]hashicorpraft.MembershipMember, len(bootstrap))
	for i, member := range bootstrap {
		revision1[i] = hashicorpraft.MembershipMember{ID: member.ID, Address: member.Address, PeerNodeID: "raft:" + member.ID, Incarnation: "one", Epoch: 9}
	}
	plan1, err := hashicorpraft.BuildMembershipPlanWithIdentities("cluster", "meta-group", 1, nil, bootstrap, revision1, map[string]string{"meta-1": fingerprint, "meta-2": fingerprint, "meta-3": fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	expanded := append(append([]hashicorpraft.MembershipMember(nil), revision1...), hashicorpraft.MembershipMember{
		ID: "meta-4", Address: "127.0.0.1:17413", PeerNodeID: "raft:meta-4", Incarnation: "one", Epoch: 9,
	})
	plan2, err := hashicorpraft.BuildMembershipPlanWithIdentities("cluster", "meta-group", 2, &plan1, bootstrap, expanded, pins)
	if err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(root, "membership-plan.json")
	if err := hashicorpraft.PublishMembershipPlanFile(planPath, plan2); err != nil {
		t.Fatal(err)
	}
	cfg := cluster.Config{
		ClusterID: "cluster", ReplicaID: "meta-4", Incarnation: "one", AuthEpoch: 9,
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-group", Generation: 2, Engine: "hashicorp-raft",
			Members: []cluster.ConsensusMember{{ID: "meta-4", Endpoint: "https://127.0.0.1:7413", Weight: 1, Priority: 1}},
			Hashicorp: &cluster.HashicorpConsensusConfig{
				GroupID: "meta-group", Generation: 2, Bind: "127.0.0.1:17413", Advertise: "127.0.0.1:17413",
				Members: []cluster.HashicorpConsensusMember{{ID: "meta-1", Address: "127.0.0.1:17410"}, {ID: "meta-2", Address: "127.0.0.1:17411"}, {ID: "meta-3", Address: "127.0.0.1:17412"}},
				CAFile:  caPath, CertificateFile: certPath, PrivateKeyFile: keyPath, ServerName: "meta-4",
				MembershipPlanFile: planPath, JoinExisting: true,
			},
		},
	}
	assembled, err := AuthorityConfigChecked(cfg, authorityDir)
	if err != nil {
		t.Fatalf("assemble added migrated voter: %v", err)
	}
	if assembled.PeerNodeID != "raft:meta-4" {
		t.Fatalf("added voter PeerNodeID=%q", assembled.PeerNodeID)
	}
	if assembled.Hashicorp == nil || assembled.Hashicorp.Membership == nil || len(assembled.Hashicorp.Membership.Members) != 4 {
		t.Fatalf("effective membership plan not carried: %+v", assembled.Hashicorp)
	}
	legacyBase, err := hashicorpraft.BuildMembershipPlan("cluster", "meta-group", 1, nil, bootstrap, bootstrap, map[string]string{"meta-1": fingerprint, "meta-2": fingerprint, "meta-3": fingerprint})
	if err != nil {
		t.Fatal(err)
	}
	legacyBootstrap := append(append([]hashicorpraft.Member(nil), bootstrap...), hashicorpraft.Member{ID: "meta-4", Address: "127.0.0.1:17413"})
	legacyPlan2, err := hashicorpraft.BuildMembershipPlan("cluster", "meta-group", 2, &legacyBase, bootstrap, legacyBootstrap, pins)
	if err != nil {
		t.Fatal(err)
	}
	legacyPath := filepath.Join(root, "membership-plan-legacy.json")
	if err := hashicorpraft.PublishMembershipPlanFile(legacyPath, legacyPlan2); err != nil {
		t.Fatal(err)
	}
	cfg.Consensus.Hashicorp.MembershipPlanFile = legacyPath
	if _, err := AuthorityConfigChecked(cfg, authorityDir); !errors.Is(err, cm.ErrMigrationMismatch) {
		t.Fatalf("plan-added voter without identity was accepted: %v", err)
	}
}

func TestAuthorityConfigCheckedLoadsV2CertificateSets(t *testing.T) {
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
	authorityDir := filepath.Join(root, "authority")
	seed, err := cm.Open(cm.Config{Directory: authorityDir, ClusterID: "cluster", NodeID: "meta-a", PeerNodeID: "legacy-peer", Incarnation: "one", Epoch: 9, Role: cm.Leader})
	if err != nil {
		t.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(authorityDir, cm.EngineHashiCorpRaft, time.Date(2026, 12, 9, 2, 3, 4, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, "cluster", "meta-group", 2, 9, []cm.HashiCorpTargetMember{{
		NodeID: "meta-a", Address: "127.0.0.1:17420", PeerNodeID: "raft:meta-a",
		Incarnation: "one", Epoch: 9, CertificateFingerprint: fingerprint,
	}}, time.Date(2026, 12, 9, 2, 3, 5, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(authorityDir), target); err != nil {
		t.Fatal(err)
	}
	bootstrap := []hashicorpraft.Member{{ID: "meta-a", Address: "127.0.0.1:17420"}}
	planned := []hashicorpraft.MembershipMember{{ID: "meta-a", Address: "127.0.0.1:17420"}}
	plan, err := hashicorpraft.BuildMembershipPlanWithCertificateSets("cluster", "meta-group", 1, nil, bootstrap, planned,
		map[string][]string{"meta-a": {fingerprint}})
	if err != nil {
		t.Fatal(err)
	}
	planPath := filepath.Join(root, "membership-plan-v2.json")
	if err := hashicorpraft.PublishMembershipPlanFile(planPath, plan); err != nil {
		t.Fatal(err)
	}
	cfg := cluster.Config{
		ClusterID: "cluster", ReplicaID: "meta-a", Incarnation: "one", AuthEpoch: 9,
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-group", Generation: 2, Engine: "hashicorp-raft",
			Members: []cluster.ConsensusMember{{ID: "meta-a", Endpoint: "https://127.0.0.1:7420", Weight: 1, Priority: 1}},
			Hashicorp: &cluster.HashicorpConsensusConfig{
				GroupID: "meta-group", Generation: 2, Bind: "127.0.0.1:17420", Advertise: "127.0.0.1:17420",
				Members:            []cluster.HashicorpConsensusMember{{ID: "meta-a", Address: "127.0.0.1:17420"}},
				CAFile:             caPath,
				CertificateFile:    certPath,
				PrivateKeyFile:     keyPath,
				ServerName:         "meta-a",
				MembershipPlanFile: planPath,
			},
		},
	}
	assembled, err := AuthorityConfigChecked(cfg, authorityDir)
	if err != nil {
		t.Fatalf("assemble v2 plan: %v", err)
	}
	if assembled.Hashicorp == nil || assembled.Hashicorp.Transport == nil {
		t.Fatal("v2 plan did not assemble a transport")
	}
	transport := assembled.Hashicorp.Transport
	if len(transport.PeerCertificates) != 0 {
		t.Fatalf("v2 transport retained legacy pins: %v", transport.PeerCertificates)
	}
	if got := transport.PeerCertificateSets["meta-a"]; len(got) != 1 || got[0] != fingerprint {
		t.Fatalf("v2 transport sets=%v", transport.PeerCertificateSets)
	}
	if err := transport.Validate("meta-a", []hashicorpraft.Member{bootstrap[0]}); err != nil {
		t.Fatalf("v2 transport validate: %v", err)
	}
}

func TestResolveHashiCorpPeerNodeIDKeepsMultiMemberLegacyFallback(t *testing.T) {
	cfg := cluster.Config{ClusterID: "cluster", ReplicaID: "meta-a", Incarnation: "one", AuthEpoch: 9}
	h := &cluster.HashicorpConsensusConfig{
		GroupID: "meta-group", Generation: 2,
		Members: []cluster.HashicorpConsensusMember{
			{ID: "meta-a", Address: "127.0.0.1:17410"},
			{ID: "meta-b", Address: "127.0.0.1:17411"},
		},
	}
	got, err := resolveHashiCorpPeerNodeID(filepath.Join(t.TempDir(), "authority"), cfg, h, nil)
	if err != nil || got != "raft:meta-group" {
		t.Fatalf("multi-member HashiCorp legacy identity=%q err=%v, want shared group fallback", got, err)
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
