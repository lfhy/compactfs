//go:build linux

package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	authcli "github.com/lfhy/compactfs/cmd/auth"
	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// TestMetaHashiCorpStartupFailover is an opt-in command-layer gate. It uses
// three real MetaServer.Run instances, TCP listeners and mutual TLS
// HashiCorp-Raft transport. The fixture remains loopback-only; it proves
// command wiring, namespace/placement activation, quorum fencing and restart,
// but it is not a cross-host or power-loss qualification.
func TestMetaHashiCorpStartupFailover(t *testing.T) {
	if os.Getenv("COMPACTFS_META_HASHICORP_INTEGRATION") != "1" {
		t.Skip("set COMPACTFS_META_HASHICORP_INTEGRATION=1 for the Meta HashiCorp startup gate")
	}
	root := t.TempDir()
	roles := filepath.Join(root, "roles")
	gwHTTP := httptest.NewUnstartedServer(nil)
	gwURL := "http://" + gwHTTP.Listener.Addr().String()
	httpAddresses := make([]string, 3)
	hashicorpAddresses := make([]string, 3)
	for i := range httpAddresses {
		httpAddresses[i] = backupFreeAddress(t)
		hashicorpAddresses[i] = backupFreeAddress(t)
	}
	metaSpecs := make([]string, 0, len(httpAddresses))
	for i, address := range httpAddresses {
		metaSpecs = append(metaSpecs, fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, address, 100-i))
	}
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", roles, "--compute-nodes", "0", "--data-nodes", "3", "--meta-server", gwURL, "--meta-raft-members", strings.Join(metaSpecs, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(roles, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	gw, err := clustergateway.New(clustergateway.Config{Advertise: gwURL, ClusterID: load("meta-1").ClusterID, Lease: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	gwHTTP.Config.Handler = gw
	gwHTTP.Start()
	t.Cleanup(func() { _ = gw.Close(); gwHTTP.Close() })
	// Auth remains the existing standalone command service. The Meta gate is
	// specifically checking the consensus engine and native Meta domains.
	authAddress := backupFreeAddress(t)
	authCfg := load("auth")
	clusterruntime.ResolveBootstrap(&authCfg, filepath.Join(roles, "auth.json"))
	authHost, authPort, err := net.SplitHostPort(authAddress)
	if err != nil {
		t.Fatal(err)
	}
	_ = authHost
	authPortNumber := 0
	if _, err := fmt.Sscanf(authPort, "%d", &authPortNumber); err != nil {
		t.Fatal(err)
	}
	authService := &authcli.AuthServer{Identity: authCfg, StatePath: filepath.Join(root, "auth.db"), Host: "127.0.0.1", Port: authPortNumber, Gateway: gwURL}
	startBackupService(t, authService.Run)

	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1", "meta-2", "meta-3"})
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	metaConfigs := make([]cluster.Config, 3)
	metaCommands := make([]*Command, 3)
	nodes := make([]*backupService, 3)
	startMeta := func(i int) {
		t.Helper()
		cfg, c := metaConfigs[i], metaCommands[i]
		nodes[i] = startBackupService(t, func(ctx context.Context) error { return (&MetaServer{command: c, Identity: cfg}).Run(ctx) })
	}
	for i := range nodes {
		name := fmt.Sprintf("meta-%d", i+1)
		cfg := load(name)
		if cfg.Consensus == nil {
			t.Fatalf("%s has no consensus config", name)
		}
		members := make([]cluster.HashicorpConsensusMember, len(hashicorpAddresses))
		for j, address := range hashicorpAddresses {
			members[j] = cluster.HashicorpConsensusMember{ID: fmt.Sprintf("meta-%d", j+1), Address: address}
		}
		pins := make(map[string]string, len(tlsFixture.pins))
		for id, pin := range tlsFixture.pins {
			pins[id] = pin
		}
		cfg.Consensus.Engine = "hashicorp-raft"
		cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{
			GroupID: cfg.Consensus.GroupID, Generation: cfg.Consensus.Generation,
			Bind: hashicorpAddresses[i], Advertise: hashicorpAddresses[i], Members: members,
			CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i],
			PrivateKeyFile: tlsFixture.keyFiles[i], ServerName: "127.0.0.1", PeerCertificates: pins,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("%s HashiCorp config: %v", name, err)
		}
		c := backupMetaCommand(t, toml, filepath.Join(roles, name+".json"), httpAddresses[i], filepath.Join(root, name))
		c.externalAuth, c.authServer = true, gwURL
		c.gatewayOptions = conf.GatewayOptions{Gateway: gwURL, Explicit: true}
		c.lease = 2 * time.Second
		c.maintenanceInterval = 100 * time.Millisecond
		metaConfigs[i], metaCommands[i] = cfg, c
	}
	for i := range nodes {
		startMeta(i)
	}
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("data-%d", i+1)
		cfg := load(id)
		c := &Command{config: filepath.Join(roles, id+".json"), directory: filepath.Join(root, id), listen: backupFreeAddress(t), heartbeat: 40 * time.Millisecond, capabilities: "storage", gatewayOptions: conf.GatewayOptions{Gateway: gwURL, Explicit: true}}
		startBackupService(t, func(ctx context.Context) error { return c.runData(ctx, cfg) })
	}

	findLeader := func() int {
		t.Helper()
		client := &http.Client{Timeout: 400 * time.Millisecond}
		defer client.CloseIdleConnections()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			for i := range nodes {
				if nodes[i] == nil || nodes[i].cancel == nil {
					continue
				}
				response, err := client.Get("http://" + httpAddresses[i] + "/healthz")
				if err == nil {
					status := response.StatusCode
					_ = response.Body.Close()
					if status == http.StatusOK {
						return i
					}
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		for i := range nodes {
			if response, err := http.Get("http://" + httpAddresses[i] + "/replicaz"); err == nil {
				body, _ := io.ReadAll(response.Body)
				_ = response.Body.Close()
				t.Logf("meta-%d status: %s", i+1, body)
			}
		}
		t.Fatal("no active HashiCorp Meta quorum leader")
		return -1
	}
	leader := findLeader()
	backupWaitReady(t, gwURL)
	credentials := load("client")
	dial := func(ctx context.Context) *clusterfs.Client {
		t.Helper()
		client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: gwURL, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, DataRoute: "proxy"})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	want := bytes.Repeat([]byte("hashicorp Meta namespace placement payload "), 160)
	write := func(name string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		client := dial(ctx)
		defer client.Close()
		file, err := client.CreateData(ctx, 1, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
			t.Fatalf("write %s: n=%d err=%v", name, n, err)
		}
		if err := file.Sync(ctx, true); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	read := func(name string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		client := dial(ctx)
		defer client.Close()
		entry, err := client.Lookup(ctx, 1, name)
		if err != nil {
			t.Fatal(err)
		}
		file, err := client.OpenData(ctx, entry.Inode)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		n, err := file.ReadAt(ctx, got, 0)
		if err != nil && err != io.EOF {
			t.Fatal(err)
		}
		if n != len(want) || !bytes.Equal(got, want) {
			t.Fatalf("read %s: n=%d payload mismatch", name, n)
		}
		_ = file.Close(ctx)
	}
	write("hashicorp-before-failover")
	oldLeader := leader
	nodes[oldLeader].stop(t)
	next := findLeader()
	if next == oldLeader {
		t.Fatalf("stopped HashiCorp Meta leader remained ready: %d", next)
	}
	read("hashicorp-before-failover")
	write("hashicorp-after-failover")
	minority := 3 - oldLeader - next
	nodes[minority].stop(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: gwURL, ClusterID: credentials.ClusterID, NodeID: credentials.MetaNodeID, AccessKeyID: credentials.AccessKeyID, SecretAccessKey: credentials.SecretAccessKey, DataRoute: "proxy"})
	if err != nil {
		t.Logf("HashiCorp Meta minority rejected the session before mutation: %v", err)
	} else {
		if _, err := client.CreateData(ctx, 1, "must-not-commit", 0); err == nil {
			t.Fatal("HashiCorp Meta minority acknowledged a mutation")
		}
		_ = client.Close()
	}
	cancel()
	if response, err := (&http.Client{Timeout: 500 * time.Millisecond}).Get("http://" + httpAddresses[next] + "/healthz"); err == nil {
		_ = response.Body.Close()
		if response.StatusCode == http.StatusOK {
			t.Fatal("HashiCorp Meta minority reported ready without a quorum")
		}
	}
	startMeta(oldLeader)
	recovered := findLeader()
	if recovered == minority {
		t.Fatalf("stopped minority unexpectedly became leader: %d", recovered)
	}
	read("hashicorp-before-failover")
	read("hashicorp-after-failover")
}

type metaHashiCorpTLS struct {
	caFile              string
	certFiles, keyFiles []string
	pins                map[string]string
	caKey               *rsa.PrivateKey
	caTemplate          *x509.Certificate
}

func writeMetaHashiCorpTLS(t *testing.T, root string, ids []string) metaHashiCorpTLS {
	t.Helper()
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "compactfs-meta-test-ca"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	result := metaHashiCorpTLS{caFile: caFile, pins: make(map[string]string, len(ids)), caKey: caKey, caTemplate: caTemplate}
	for _, id := range ids {
		certFile, keyFile, pin := writeMetaHashiCorpLeaf(t, root, id, caTemplate, caKey)
		result.certFiles = append(result.certFiles, certFile)
		result.keyFiles = append(result.keyFiles, keyFile)
		result.pins[id] = pin
	}
	return result
}

// writeMetaHashiCorpLeaf mints one replacement leaf under the existing test CA.
// The returned files can be loaded by the product certificate-rotation CLI.
func writeMetaHashiCorpLeaf(t *testing.T, root, id string, caTemplate *x509.Certificate, caKey *rsa.PrivateKey) (string, string, string) {
	t.Helper()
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
	return certFile, keyFile, hex.EncodeToString(sum[:])
}
