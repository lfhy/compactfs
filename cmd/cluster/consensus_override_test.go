package clusterruntime

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func consensusOverrideConfig() cluster.Config {
	secret := strings.Repeat("s", 32)
	return cluster.Config{
		Version: cluster.ProtocolVersion, Role: "meta", ClusterID: "cluster", Incarnation: "one",
		MetaNodeID: "meta-a", NodeID: "meta-a", MetaServer: "https://meta-a:7410",
		ReplicaID: "meta-a", ReplicaAccessKeyID: "meta-a", ReplicaSecretAccessKey: secret,
		Identities: map[string]cluster.Identity{
			"meta-a": {Principal: "meta-a", SecretAccessKey: secret, Roles: []string{"meta"}},
		},
		NodeKeys: map[string]cluster.NodeKeys{
			"meta-a": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)},
		},
		Consensus: &cluster.ConsensusConfig{
			Version: 1, GroupID: "meta-group", Generation: 1,
			Members: []cluster.ConsensusMember{{ID: "meta-a", Endpoint: "https://meta-a:7410", Weight: 1, Priority: 1}},
		},
	}
}

func completeConsensusOverride() ConsensusOverrideOptions {
	return ConsensusOverrideOptions{
		Engine: "hashicorp-raft", HashicorpBind: "127.0.0.1:17410", HashicorpAdvertise: "meta-a:17410",
		HashicorpCAFile: "ca.pem", HashicorpCertificateFile: "meta-a.pem", HashicorpPrivateKeyFile: "meta-a.key",
		HashicorpServerName: "compactfs-raft", HashicorpMembers: "meta-a@meta-a:17410",
		HashicorpPeerCertificates: "meta-a=" + strings.Repeat("a", 64),
	}
}

func productionConsensusOverride() ConsensusOverrideOptions {
	options := completeConsensusOverride()
	options.HashicorpBind = "192.0.2.10:17410"
	options.ProductionPreflight = true
	return options
}

func TestApplyConsensusOverrideBuildsHashicorpIdentity(t *testing.T) {
	cfg := consensusOverrideConfig()
	if err := ApplyConsensusOverride(&cfg, completeConsensusOverride()); err != nil {
		t.Fatal(err)
	}
	if cfg.Consensus.Engine != "hashicorp-raft" || cfg.Consensus.Hashicorp == nil || cfg.Consensus.Hashicorp.Members[0].Address != "meta-a:17410" {
		t.Fatalf("override not applied: %+v", cfg.Consensus)
	}
}

func TestApplyConsensusOverrideDefaultKeepsWeighted(t *testing.T) {
	cfg := consensusOverrideConfig()
	if err := ApplyConsensusOverride(&cfg, ConsensusOverrideOptions{}); err != nil {
		t.Fatal(err)
	}
	if cfg.Consensus.Engine != "" || cfg.Consensus.Hashicorp != nil {
		t.Fatalf("default changed identity: %+v", cfg.Consensus)
	}
}

func TestApplyConsensusOverrideProductionPreflight(t *testing.T) {
	cfg := consensusOverrideConfig()
	options := productionConsensusOverride()
	caFile, certFile, keyFile, pin := writeProductionConsensusTLS(t, t.TempDir(), options.HashicorpServerName, time.Now().Add(24*time.Hour))
	options.HashicorpCAFile = caFile
	options.HashicorpCertificateFile = certFile
	options.HashicorpPrivateKeyFile = keyFile
	options.HashicorpPeerCertificates = "meta-a=" + pin
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatalf("concrete non-loopback identity rejected: %v", err)
	}

	weighted := consensusOverrideConfig()
	if err := ApplyConsensusOverride(&weighted, ConsensusOverrideOptions{ProductionPreflight: true}); err == nil || !strings.Contains(err.Error(), "requires --consensus-engine=hashicorp-raft") {
		t.Fatalf("weighted production preflight error = %v", err)
	}
}

func TestApplyConsensusOverrideProductionPreflightValidatesTLS(t *testing.T) {
	tests := []struct {
		name        string
		serverName  string
		notAfter    time.Time
		pinOverride string
		want        string
	}{
		{name: "wrong certificate pin", serverName: "compactfs-raft", notAfter: time.Now().Add(24 * time.Hour), pinOverride: strings.Repeat("b", 64), want: "does not match the pinned certificate"},
		{name: "certificate misses server name", serverName: "other.example", notAfter: time.Now().Add(24 * time.Hour), want: "does not cover server name"},
		{name: "expired certificate", serverName: "compactfs-raft", notAfter: time.Now().Add(-time.Hour), want: "does not chain"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := consensusOverrideConfig()
			options := productionConsensusOverride()
			caFile, certFile, keyFile, pin := writeProductionConsensusTLS(t, t.TempDir(), test.serverName, test.notAfter)
			options.HashicorpCAFile = caFile
			options.HashicorpCertificateFile = certFile
			options.HashicorpPrivateKeyFile = keyFile
			options.HashicorpPeerCertificates = "meta-a=" + pin
			if test.pinOverride != "" {
				options.HashicorpPeerCertificates = "meta-a=" + test.pinOverride
			}
			err := ApplyConsensusOverride(&cfg, options)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("production TLS preflight error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func writeProductionConsensusTLS(t *testing.T, dir, serverName string, notAfter time.Time) (string, string, string, string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "compactfs-production-preflight-ca"},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: time.Now().Add(48 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "meta-a"},
		NotBefore: time.Now().Add(-2 * time.Hour), NotAfter: notAfter,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:    []string{serverName},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	certFile := filepath.Join(dir, "meta-a.pem")
	keyFile := filepath.Join(dir, "meta-a.key")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(leafDER)
	return caFile, certFile, keyFile, hex.EncodeToString(sum[:])
}

func TestApplyConsensusOverrideProductionPreflightRejectsUnsafeAddresses(t *testing.T) {
	tests := []struct {
		name   string
		change func(*cluster.Config, *ConsensusOverrideOptions)
		want   string
	}{
		{
			name: "loopback MetaServer",
			change: func(cfg *cluster.Config, _ *ConsensusOverrideOptions) {
				cfg.MetaServer = "https://127.0.0.1:7410"
			},
			want: "loopback",
		},
		{
			name: "loopback MetaServers",
			change: func(cfg *cluster.Config, _ *ConsensusOverrideOptions) {
				cfg.MetaServers = []string{"https://[::1]:7410"}
			},
			want: "loopback",
		},
		{
			name: "localhost consensus endpoint",
			change: func(cfg *cluster.Config, _ *ConsensusOverrideOptions) {
				cfg.Consensus.Members[0].Endpoint = "https://LOCALHOST.:7410"
			},
			want: "loopback",
		},
		{
			name: "loopback bind",
			change: func(_ *cluster.Config, options *ConsensusOverrideOptions) {
				options.HashicorpBind = "[::1]:17410"
			},
			want: "loopback",
		},
		{
			name: "unspecified advertise",
			change: func(_ *cluster.Config, options *ConsensusOverrideOptions) {
				options.HashicorpAdvertise = "0.0.0.0:17410"
				options.HashicorpMembers = "meta-a@0.0.0.0:17410"
			},
			want: "unspecified",
		},
		{
			name: "malformed transport host",
			change: func(_ *cluster.Config, options *ConsensusOverrideOptions) {
				options.HashicorpAdvertise = "bad_host:17410"
				options.HashicorpMembers = "meta-a@bad_host:17410"
			},
			want: "malformed DNS",
		},
		{
			name: "ambiguous numeric host",
			change: func(_ *cluster.Config, options *ConsensusOverrideOptions) {
				options.HashicorpBind = "127.1:17410"
			},
			want: "ambiguous numeric",
		},
		{
			name: "service endpoint without port",
			change: func(cfg *cluster.Config, _ *ConsensusOverrideOptions) {
				cfg.MetaServer = "https://meta-a"
			},
			want: "host:port",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := consensusOverrideConfig()
			options := productionConsensusOverride()
			test.change(&cfg, &options)
			err := ApplyConsensusOverride(&cfg, options)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("production preflight error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func TestApplyConsensusOverrideProductionPreflightChecksPlannedVoters(t *testing.T) {
	bootstrap := []hashicorpraft.Member{{ID: "meta-a", Address: "meta-a:17410"}}
	planned := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "127.0.0.1:17411"},
	}
	cfg := consensusOverrideConfig()
	options := productionConsensusOverride()
	options.HashicorpMembers = "meta-a@meta-a:17410"
	options.HashicorpMembershipPlan = publishConsensusOverridePlan(t, bootstrap, planned)
	err := ApplyConsensusOverride(&cfg, options)
	if err == nil || !strings.Contains(err.Error(), "planned member meta-b") || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("planned loopback voter error = %v", err)
	}
}

func TestProductionHostPortValidation(t *testing.T) {
	for _, address := range []string{
		"127.0.0.1:17410", "[::1]:17410", "localhost:17410", "LOCALHOST.:17410",
		"0.0.0.0:17410", "[::]:17410", "[::ffff:127.0.0.1]:17410",
		"127.1:17410", "0x7f000001:17410", "bad_host:17410", "meta-a",
		"meta-a:0", "meta-a:+80", "meta-a:65536", "meta-a:not-a-port", "[fe80::1]:17410",
	} {
		if err := validateProductionHostPort("test", address); err == nil {
			t.Errorf("unsafe address %q accepted", address)
		}
	}
	for _, address := range []string{
		"meta-a:17410", "meta.cluster.example:17410", "192.0.2.10:17410", "[2001:db8::1]:17410",
	} {
		if err := validateProductionHostPort("test", address); err != nil {
			t.Errorf("concrete address %q rejected: %v", address, err)
		}
	}
}

func TestApplyConsensusOverrideRejectsIncompleteAndDowngrade(t *testing.T) {
	cfg := consensusOverrideConfig()
	incomplete := completeConsensusOverride()
	incomplete.HashicorpPeerCertificates = ""
	if err := ApplyConsensusOverride(&cfg, incomplete); err == nil {
		t.Fatal("incomplete HashiCorp configuration accepted")
	}
	cfg = consensusOverrideConfig()
	cfg.Consensus.Engine = "hashicorp-raft"
	cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{GroupID: "meta-group", Generation: 1}
	if err := ApplyConsensusOverride(&cfg, ConsensusOverrideOptions{Engine: "weighted-raft"}); err == nil {
		t.Fatal("HashiCorp downgrade accepted")
	} else if !strings.Contains(err.Error(), "downgrade") {
		t.Fatalf("unexpected downgrade error: %v", err)
	}
}

func TestApplyConsensusOverrideValidatesMembershipPlanBootstrap(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planPath := publishConsensusOverridePlan(t, bootstrap, bootstrap)
	cfg := consensusOverrideConfig()
	options := completeConsensusOverride()
	options.HashicorpMembers = "meta-a@meta-a:17410,meta-b@meta-b:17411,meta-c@meta-c:17412"
	options.HashicorpMembershipPlan = planPath
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatal(err)
	}
	h := cfg.Consensus.Hashicorp
	if h == nil || h.MembershipPlanFile != planPath || h.JoinExisting || len(h.Members) != 3 {
		t.Fatalf("membership plan override not applied: %+v", h)
	}
}

func TestApplyConsensusOverrideAcceptsJoinPlanWithBootstrapContext(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planned := append(append([]hashicorpraft.Member(nil), bootstrap...),
		hashicorpraft.Member{ID: "meta-d", Address: "meta-d:17413"})
	planPath := publishConsensusOverridePlan(t, bootstrap, planned)
	cfg := consensusOverrideForLocal("meta-d")
	options := ConsensusOverrideOptions{
		Engine: "hashicorp-raft", HashicorpBind: "127.0.0.1:17413", HashicorpAdvertise: "meta-d:17413",
		HashicorpCAFile: "ca.pem", HashicorpCertificateFile: "meta-d.pem", HashicorpPrivateKeyFile: "meta-d.key",
		HashicorpServerName:     "compactfs-raft",
		HashicorpMembers:        "meta-a@meta-a:17410,meta-b@meta-b:17411,meta-c@meta-c:17412",
		HashicorpMembershipPlan: planPath, HashicorpJoinExisting: true,
	}
	if err := ApplyConsensusOverride(&cfg, options); err != nil {
		t.Fatal(err)
	}
	h := cfg.Consensus.Hashicorp
	if h == nil || h.MembershipPlanFile != planPath || !h.JoinExisting || len(h.Members) != 3 {
		t.Fatalf("membership plan join override not applied: %+v", h)
	}
}

func TestApplyConsensusOverrideRejectsUnverifiableMembershipBootstrap(t *testing.T) {
	bootstrap := []hashicorpraft.Member{
		{ID: "meta-a", Address: "meta-a:17410"},
		{ID: "meta-b", Address: "meta-b:17411"},
		{ID: "meta-c", Address: "meta-c:17412"},
	}
	planned := append(append([]hashicorpraft.Member(nil), bootstrap...),
		hashicorpraft.Member{ID: "meta-d", Address: "meta-d:17413"})
	planPath := publishConsensusOverridePlan(t, bootstrap, planned)

	tests := []struct {
		name   string
		cfg    cluster.Config
		change func(*ConsensusOverrideOptions)
		want   string
	}{
		{
			name: "join without static bootstrap context",
			cfg:  consensusOverrideForLocal("meta-d"),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembers = ""
				o.HashicorpMembershipPlan = planPath
				o.HashicorpJoinExisting = true
			},
			want: "static bootstrap",
		},
		{
			name: "join without plan",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpJoinExisting = true
			},
			want: "join-existing requires a membership plan",
		},
		{
			name: "missing plan",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembershipPlan = planPath + ".missing"
			},
			want: "does not exist",
		},
		{
			name: "plan bound to another bootstrap",
			cfg:  consensusOverrideConfig(),
			change: func(o *ConsensusOverrideOptions) {
				o.HashicorpMembers = "meta-a@meta-a:27410,meta-b@meta-b:27411,meta-c@meta-c:27412"
				o.HashicorpMembershipPlan = planPath
			},
			want: "bootstrap digest",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			options := completeConsensusOverride()
			test.change(&options)
			cfg := test.cfg
			err := ApplyConsensusOverride(&cfg, options)
			if err == nil {
				t.Fatalf("unverifiable bootstrap accepted: %+v", cfg.Consensus.Hashicorp)
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("unexpected error %q, want substring %q", err, test.want)
			}
		})
	}
}

func publishConsensusOverridePlan(t *testing.T, bootstrap, planned []hashicorpraft.Member) string {
	t.Helper()
	plan, err := hashicorpraft.BuildMembershipPlan("cluster", "meta-group", 1, nil, bootstrap, planned, nil)
	if err != nil {
		t.Fatal(err)
	}
	path := t.TempDir() + "/membership-plan.json"
	if err := hashicorpraft.PublishMembershipPlanFile(path, plan); err != nil {
		t.Fatal(err)
	}
	return path
}

func consensusOverrideForLocal(id string) cluster.Config {
	cfg := consensusOverrideConfig()
	secret := strings.Repeat("s", 32)
	cfg.MetaNodeID, cfg.NodeID, cfg.MetaServer = id, id, "https://"+id+":7410"
	cfg.ReplicaID, cfg.ReplicaAccessKeyID, cfg.ReplicaSecretAccessKey = id, id, secret
	cfg.Identities = map[string]cluster.Identity{
		id: {Principal: id, SecretAccessKey: secret, Roles: []string{"meta"}},
	}
	cfg.NodeKeys = map[string]cluster.NodeKeys{
		id: {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)},
	}
	cfg.Consensus.Members = []cluster.ConsensusMember{{ID: id, Endpoint: "https://" + id + ":7410", Weight: 1, Priority: 1}}
	return cfg
}

func TestParseHashicorpOverrideMaterial(t *testing.T) {
	members, err := parseHashicorpMembers("a@[::1]:17410,b@127.0.0.1:17411")
	if err != nil || len(members) != 2 {
		t.Fatalf("members=%+v err=%v", members, err)
	}
	if _, err := parseHashicorpMembers("a@127.0.0.1:1,a@127.0.0.1:2"); err == nil {
		t.Fatal("duplicate member ID accepted")
	}
	pins, err := parseHashicorpPins("a=" + strings.Repeat("a", 64))
	if err != nil || len(pins) != 1 {
		t.Fatalf("pins=%v err=%v", pins, err)
	}
}
