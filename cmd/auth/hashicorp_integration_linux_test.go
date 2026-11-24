//go:build linux

package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

// TestAuthHashiCorpStartupFailover exercises the command-layer AuthServer
// wiring with three real HashiCorp Raft transports. The existing Authority
// process test proves the engine in isolation; this gate additionally proves
// that Auth opens its native store, publishes the typed seed through the
// command's activation callback, and keeps admin RPCs behind the same leader
// and majority barrier. It is opt-in because it owns three listeners and
// generates a local test CA.
func TestAuthHashiCorpStartupFailover(t *testing.T) {
	if os.Getenv("COMPACTFS_AUTH_HASHICORP_INTEGRATION") != "1" {
		t.Skip("set COMPACTFS_AUTH_HASHICORP_INTEGRATION=1 for the Auth HashiCorp startup gate")
	}
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	httpAddresses := make([]string, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range httpAddresses {
		httpAddresses[i] = backupFreeAddress(t)
		hashicorpAddresses[i] = backupFreeAddress(t)
	}
	authMembers := make([]string, len(httpAddresses))
	for i, address := range httpAddresses {
		authMembers[i] = fmt.Sprintf("auth-%d@http://%s@1@100", i+1, address)
	}
	initialize := servercli.New(conf.GatewayOptions{})
	if err := initialize.Init("init", "--directory", roles, "--data-nodes", "3", "--meta-server", "http://127.0.0.1:7410", "--auth-raft-members", strings.Join(authMembers, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}

	tlsFixture := writeAuthHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"auth-1", "auth-2", "auth-3"})
	nodes := make([]*authRaftTestNode, 0, 3)
	for i := range httpAddresses {
		path := filepath.Join(roles, fmt.Sprintf("auth-%d.json", i+1))
		cfg, err := cluster.LoadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Consensus == nil {
			t.Fatalf("auth-%d has no consensus config", i+1)
		}
		hashicorpMembers := make([]cluster.HashicorpConsensusMember, len(hashicorpAddresses))
		for j, address := range hashicorpAddresses {
			hashicorpMembers[j] = cluster.HashicorpConsensusMember{ID: fmt.Sprintf("auth-%d", j+1), Address: address}
		}
		pins := make(map[string]string, len(tlsFixture.pins))
		for id, pin := range tlsFixture.pins {
			pins[id] = pin
		}
		cfg.Consensus.Engine = "hashicorp-raft"
		cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{
			GroupID: cfg.Consensus.GroupID, Generation: cfg.Consensus.Generation,
			Bind: hashicorpAddresses[i], Advertise: hashicorpAddresses[i], Members: hashicorpMembers,
			CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i],
			PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: pins,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("hashicorp auth-%d config: %v", i+1, err)
		}
		port := authTestPort(t, httpAddresses[i])
		nodes = append(nodes, &authRaftTestNode{config: cfg, url: "http://" + httpAddresses[i], server: AuthServer{
			Identity: cfg, StatePath: filepath.Join(root, fmt.Sprintf("state-%d.db", i+1)),
			Host: "127.0.0.1", Port: port, Advertise: "http://" + httpAddresses[i],
		}})
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			if node.cancel != nil {
				stopAuthRaftTestNode(t, node)
			}
		}
	})
	for _, node := range nodes {
		startAuthRaftTestNode(t, node)
	}
	leader := waitAuthRaftTestLeader(t, nodes)
	admin, err := cluster.LoadConfig(filepath.Join(roles, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	client := authRaftTestClient(t, nodes[leader].url, nodes[leader].config, admin.AccessKeyID, admin.SecretAccessKey)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if catalog, err := client.Catalog(ctx); err != nil || len(catalog) != 1 {
		t.Fatalf("HashiCorp Auth initial catalog=%+v err=%v", catalog, err)
	}
	policy, err := client.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "hashicorp-startup"})
	if err != nil || policy.Name != "hashicorp-startup" {
		t.Fatalf("HashiCorp Auth seed/namespace commit policy=%+v err=%v", policy, err)
	}

	oldLeader := leader
	stopAuthRaftTestNode(t, nodes[oldLeader])
	next := waitAuthRaftTestLeader(t, nodes)
	if next == oldLeader {
		t.Fatalf("stopped Auth leader remained ready: %d", next)
	}
	nextClient := authRaftTestClient(t, nodes[next].url, nodes[next].config, admin.AccessKeyID, admin.SecretAccessKey)
	if catalog, err := nextClient.Catalog(ctx); err != nil || len(catalog) != 2 || catalog[1].Name != "hashicorp-startup" {
		t.Fatalf("HashiCorp Auth failover lost committed namespace catalog=%+v err=%v", catalog, err)
	}

	minority := 3 - oldLeader - next
	stopAuthRaftTestNode(t, nodes[minority])
	if _, err := nextClient.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "must-not-commit"}); err == nil {
		t.Fatal("HashiCorp Auth minority acknowledged a namespace mutation")
	}
	if response, err := (&http.Client{Timeout: 500 * time.Millisecond}).Get(nodes[next].url + "/healthz"); err == nil {
		_ = response.Body.Close()
		if response.StatusCode == http.StatusOK {
			t.Fatal("HashiCorp Auth minority reported ready without a quorum")
		}
	}

	startAuthRaftTestNode(t, nodes[oldLeader])
	recovered := waitAuthRaftTestLeader(t, nodes)
	recoveredClient := authRaftTestClient(t, nodes[recovered].url, nodes[recovered].config, admin.AccessKeyID, admin.SecretAccessKey)
	if catalog, err := recoveredClient.Catalog(ctx); err != nil || len(catalog) != 2 || catalog[1].Name != "hashicorp-startup" {
		t.Fatalf("HashiCorp Auth recovery catalog=%+v err=%v", catalog, err)
	}
}

type authHashiCorpTLS struct {
	caFile    string
	certFiles []string
	keyFiles  []string
	pins      map[string]string
}

func writeAuthHashiCorpTLS(t *testing.T, root string, ids []string) authHashiCorpTLS {
	t.Helper()
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "compactfs-auth-test-ca"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	result := authHashiCorpTLS{caFile: caFile, pins: make(map[string]string, len(ids))}
	for _, id := range ids {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
		if err != nil {
			t.Fatal(err)
		}
		template := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: id}, DNSNames: []string{"localhost"}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, BasicConstraintsValid: true}
		der, err := x509.CreateCertificate(rand.Reader, template, caTemplate, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		certFile, keyFile := filepath.Join(root, id+".pem"), filepath.Join(root, id+".key")
		if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}), 0o600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(der)
		result.certFiles = append(result.certFiles, certFile)
		result.keyFiles = append(result.keyFiles, keyFile)
		result.pins[id] = hex.EncodeToString(sum[:])
	}
	return result
}

func authTestPort(t *testing.T, address string) int {
	t.Helper()
	_, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	return port
}
