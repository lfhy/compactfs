//go:build linux

package hashicorpraft_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	hashicorpraft "github.com/lfhy/compactfs/utils/hashicorpraft"
)

// loadTLSProcessSpec rebuilds the child's TLS identity strictly from files the
// parent test wrote. Missing or unreadable material is fatal; there is no
// plaintext or "insecure" fallback.
func loadTLSProcessSpec(certFile, keyFile, caFile, peersJSON, serverName string) (*hashicorpraft.SecureTransport, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("ca file has no certificates")
	}
	var peers map[string]string
	if err := json.Unmarshal([]byte(peersJSON), &peers); err != nil {
		return nil, err
	}
	if len(peers) == 0 {
		return nil, errors.New("empty peer fingerprint table")
	}
	return &hashicorpraft.SecureTransport{
		Certificate:      cert,
		RootCAs:          pool,
		ServerName:       serverName,
		PeerCertificates: peers,
		HandshakeTimeout: 3 * time.Second,
	}, nil
}

type tlsFixture struct {
	caFile string
	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
	certs  map[string]tls.Certificate
	pins   map[string]string
}

func buildTLSFixture(t *testing.T, dir string, ids []string) tlsFixture {
	t.Helper()
	caCert, caKey := generateCA(t)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caCert.Raw})
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	fixture := tlsFixture{caFile: caFile, caCert: caCert, caKey: caKey,
		certs: map[string]tls.Certificate{}, pins: map[string]string{}}
	for _, id := range ids {
		cert, fingerprint := issueLeaf(t, caCert, caKey, id)
		fixture.certs[id] = cert
		fixture.pins[id] = fingerprint
		writeLeafFiles(t, dir, id, cert)
	}
	return fixture
}

func generateCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "compactfs-tls-process-ca"},
		NotBefore:             time.Now().Add(-6 * time.Hour),
		NotAfter:              time.Now().Add(72 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func issueLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, name string) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-6 * time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}),
	)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return cert, hex.EncodeToString(sum[:])
}

func writeLeafFiles(t *testing.T, dir, name string, cert tls.Certificate) {
	t.Helper()
	if len(cert.Certificate) == 0 {
		t.Fatal("empty certificate")
	}
	key, ok := cert.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		t.Fatalf("unexpected private key type %T", cert.PrivateKey)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".crt"),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name+".key"),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestHashicorpRaftThreeProcessTLSFailover runs the real subprocess cluster with
// mutual TLS and static-identity binding, then kills the leader and requires a
// new leader to commit.
func TestHashicorpRaftThreeProcessTLSFailover(t *testing.T) {
	if os.Getenv(helperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	ids := []string{"tls-1", "tls-2", "tls-3"}
	fixture := buildTLSFixture(t, root, ids)
	addrs := []string{reserveTCPAddr(t), reserveTCPAddr(t), reserveTCPAddr(t)}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addrs[i]}
	}
	const (
		group      = "tls-process-group"
		generation = uint64(2)
		epoch      = uint64(11)
	)
	children := make([]*processNode, 0, len(ids))
	for i := range ids {
		spec := nodeSpec{
			Dir:     filepath.Join(root, ids[i]),
			Cluster: "tls-process-cluster",
			ID:      ids[i],
			Bind:    addrs[i],
			Members: members,
			TLS: &tlsProcessSpec{
				CertFile:   filepath.Join(root, ids[i]+".crt"),
				KeyFile:    filepath.Join(root, ids[i]+".key"),
				CAFile:     fixture.caFile,
				Peers:      fixture.pins,
				ServerName: "127.0.0.1",
				GroupID:    group,
				Generation: generation,
				Epoch:      epoch,
			},
		}
		if err := os.Mkdir(spec.Dir, 0o700); err != nil {
			t.Fatal(err)
		}
		children = append(children, startProcessNode(t, spec))
	}
	leader := waitForLeader(t, children, 30*time.Second)
	waitForLeaderContact(t, children, leader.spec.ID, 15*time.Second)
	leader.barrier(t)

	want := map[string]string{"tls-before-1": "a", "tls-before-2": "b"}
	for key, value := range want {
		leader.propose(t, key, value)
	}
	waitForStateKeys(t, children, want, 20*time.Second)

	leader.kill(t)
	survivors := make([]*processNode, 0, len(children)-1)
	for _, child := range children {
		if child != leader {
			survivors = append(survivors, child)
		}
	}
	newLeader := waitForLeader(t, survivors, 40*time.Second)
	if newLeader.spec.ID == leader.spec.ID {
		t.Fatal("killed leader still reported as leader")
	}
	newLeader.barrier(t)
	newLeader.propose(t, "tls-after", "c")
	want["tls-after"] = "c"
	waitForStateKeys(t, survivors, want, 20*time.Second)

	if err := probeForeignCluster(t, children, fixture); !errors.Is(err, hashicorpraft.ErrTransportIdentity) {
		t.Fatalf("foreign cluster identity was not rejected by the live cluster: %v", err)
	}
}

// TestHashicorpRaftThreeProcessTLSRejectsForeignIncarnation keeps two voters
// on the same Authority incarnation and starts the third with a different one.
// The matching pair must still form a quorum; the foreign process must remain
// outside the Raft connection set even though its certificate and static node
// ID are otherwise valid.
func TestHashicorpRaftThreeProcessTLSRejectsForeignIncarnation(t *testing.T) {
	if os.Getenv(helperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	ids := []string{"tls-inc-1", "tls-inc-2", "tls-inc-3"}
	fixture := buildTLSFixture(t, root, ids)
	addrs := []string{reserveTCPAddr(t), reserveTCPAddr(t), reserveTCPAddr(t)}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addrs[i]}
	}
	const (
		group      = "tls-incarnation-group"
		generation = uint64(2)
		epoch      = uint64(11)
	)
	children := make([]*processNode, 0, len(ids))
	for i := range ids {
		incarnation := "inc-1"
		if i == 2 {
			incarnation = "inc-foreign"
		}
		spec := nodeSpec{
			Dir:         filepath.Join(root, ids[i]),
			Cluster:     "tls-incarnation-cluster",
			ID:          ids[i],
			Bind:        addrs[i],
			Incarnation: incarnation,
			Members:     members,
			TLS: &tlsProcessSpec{
				CertFile:   filepath.Join(root, ids[i]+".crt"),
				KeyFile:    filepath.Join(root, ids[i]+".key"),
				CAFile:     fixture.caFile,
				Peers:      fixture.pins,
				ServerName: "127.0.0.1",
				GroupID:    group,
				Generation: generation,
				Epoch:      epoch,
			},
		}
		if err := os.Mkdir(spec.Dir, 0o700); err != nil {
			t.Fatal(err)
		}
		children = append(children, startProcessNode(t, spec))
	}

	matching := children[:2]
	leader := waitForLeader(t, matching, 30*time.Second)
	waitForLeaderContact(t, matching, leader.spec.ID, 15*time.Second)
	leader.barrier(t)
	leader.propose(t, "incarnation-bound", "accepted")
	waitForStateKeys(t, matching, map[string]string{"incarnation-bound": "accepted"}, 20*time.Second)
	waitFor(t, "foreign incarnation remains without a leader", 5*time.Second, func() bool {
		status, ok := children[2].status()
		return ok && status.State != "Leader" && status.LeaderID == ""
	}, func() string {
		status, _ := children[2].status()
		return fmt.Sprintf("status=%+v\n%s", status, children[2].output())
	})
}

// probeForeignCluster dials a live TLS member with a certificate that chains to
// the cluster CA but is not pinned to any static member, then sends a hello
// claiming a foreign cluster. TLS must succeed and the static-identity check
// must drop the connection; this is a real socket from a separate process.
type tlsProbeTarget struct{ ID, Address string }

func liveTLSProbeTargets(nodes []*processNode) []tlsProbeTarget {
	var targets []tlsProbeTarget
	for _, node := range nodes {
		select {
		case <-node.done:
			continue
		default:
		}
		targets = append(targets, tlsProbeTarget{ID: node.spec.ID, Address: node.spec.Bind})
	}
	return targets
}

func probeForeignCluster(t *testing.T, nodes []*processNode, fixture tlsFixture) error {
	t.Helper()
	return probeForeignClusterTargets(t, liveTLSProbeTargets(nodes), fixture)
}

func probeForeignClusterTargets(t *testing.T, targets []tlsProbeTarget, fixture tlsFixture) error {
	t.Helper()
	intruderCert, _ := issueLeaf(t, fixture.caCert, fixture.caKey, "intruder")
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{intruderCert},
		RootCAs:      x509.NewCertPool(),
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	}
	pool := x509.NewCertPool()
	caPEM, err := os.ReadFile(fixture.caFile)
	if err != nil {
		return err
	}
	pool.AppendCertsFromPEM(caPEM)
	tlsConfig.RootCAs = pool
	hello := map[string]any{
		"format": "compactfs-hashicorp-raft-transport", "version": 1,
		"cluster_id": "other-cluster", "group_id": "tls-process-group",
		"generation": 2, "epoch": 11, "incarnation": "inc-1",
		"node_id": "tls-1", "cert_fingerprint": strings.Repeat("0", 64),
	}
	payload, err := json.Marshal(hello)
	if err != nil {
		return err
	}
	frame := make([]byte, 0, len("CPFS-RFT1")+4+len(payload))
	frame = append(frame, []byte("CPFS-RFT1")...)
	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(len(payload)))
	frame = append(frame, length[:]...)
	frame = append(frame, payload...)
	deadline := time.Now().Add(5 * time.Second)
	var last error
	for _, target := range targets {
		raw, err := net.DialTimeout("tcp", target.Address, time.Second)
		if err != nil {
			last = err
			continue
		}
		conn := tls.Client(raw, tlsConfig)
		_ = conn.SetDeadline(deadline)
		if err := conn.Handshake(); err != nil {
			_ = raw.Close()
			return fmt.Errorf("intruder TLS handshake failed before identity check: %w", err)
		}
		state := conn.ConnectionState()
		if len(state.PeerCertificates) == 0 {
			_ = conn.Close()
			return errors.New("probe server has no certificate")
		}
		sum := sha256.Sum256(state.PeerCertificates[0].Raw)
		if fixture.pins[target.ID] != hex.EncodeToString(sum[:]) {
			_ = conn.Close()
			return errors.New("probe server is not the targeted pinned member")
		}
		if _, err := conn.Write(frame); err != nil {
			_ = conn.Close()
			return fmt.Errorf("write foreign hello: %w", err)
		}
		// The server sends its own hello first; consume it, then require the
		// connection to be dropped rather than left open for raft traffic.
		header := make([]byte, len("CPFS-RFT1")+4)
		if _, err := io.ReadFull(conn, header); err != nil {
			_ = conn.Close()
			return fmt.Errorf("read probe server hello: %w", err)
		}
		if string(header[:len("CPFS-RFT1")]) != "CPFS-RFT1" {
			_ = conn.Close()
			return errors.New("bad probe server hello magic")
		}
		size := int(binary.BigEndian.Uint32(header[len("CPFS-RFT1"):]))
		if size <= 0 || size > 8192 {
			_ = conn.Close()
			return errors.New("invalid probe server hello size")
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(conn, body); err != nil {
			_ = conn.Close()
			return fmt.Errorf("read probe server hello body: %w", err)
		}
		var remote struct {
			Format          string `json:"format"`
			Version         int    `json:"version"`
			NodeID          string `json:"node_id"`
			CertFingerprint string `json:"cert_fingerprint"`
		}
		if err := json.Unmarshal(body, &remote); err != nil || remote.Format != "compactfs-hashicorp-raft-transport" || remote.Version != 1 || remote.NodeID != target.ID || remote.CertFingerprint != fixture.pins[target.ID] {
			_ = conn.Close()
			return errors.New("unexpected probe server identity")
		}
		_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, err := conn.Read(make([]byte, 1)); err != nil {
			_ = conn.Close()
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				return fmt.Errorf("intruder connection stayed open")
			}
			if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
				return hashicorpraft.ErrTransportIdentity
			}
			return fmt.Errorf("unexpected probe read failure: %w", err)
		}
		_ = conn.Close()
		return fmt.Errorf("intruder received raft data")
	}
	if last != nil {
		return last
	}
	return errors.New("no live TLS probe target")
}
