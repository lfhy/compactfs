package hashicorpraft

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
	"github.com/hashicorp/raft"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type testAuthority struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
	pem  []byte
}

func newTestAuthority(t *testing.T) *testAuthority {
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
		Subject:               pkix.Name{CommonName: "compactfs-raft-test-ca"},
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
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testAuthority{cert: cert, key: key, pool: pool,
		pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

// issue mints a leaf certificate for 127.0.0.1 and returns it with the
// lowercase hex SHA-256 of the leaf DER bytes.
func (a *testAuthority) issue(t *testing.T, name string) (tls.Certificate, string) {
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
	der, err := x509.CreateCertificate(rand.Reader, template, a.cert, &key.PublicKey, a.key)
	if err != nil {
		t.Fatal(err)
	}
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(leafPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return cert, hex.EncodeToString(sum[:])
}

func (a *testAuthority) write(t *testing.T, dir string) (caFile string) {
	t.Helper()
	caFile = filepath.Join(dir, "ca.pem")
	if err := writeTestFile(caFile, a.pem); err != nil {
		t.Fatal(err)
	}
	return caFile
}

func writeCertificateFiles(t *testing.T, dir, name string, cert tls.Certificate) (certFile, keyFile string) {
	t.Helper()
	if len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		t.Fatal("incomplete certificate")
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	keyDER, err := x509.MarshalECPrivateKey(cert.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	certFile = filepath.Join(dir, name+".crt")
	keyFile = filepath.Join(dir, name+".key")
	if err := writeTestFile(certFile, certPEM); err != nil {
		t.Fatal(err)
	}
	if err := writeTestFile(keyFile, keyPEM); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func writeTestFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o600)
}

func TestSecureTransportValidateRejectsIncompleteIdentity(t *testing.T) {
	ca := newTestAuthority(t)
	cert, fingerprint := ca.issue(t, "transport-validate")
	members := []Member{
		{ID: "node-1", Address: "127.0.0.1:1"},
		{ID: "node-2", Address: "127.0.0.1:2"},
	}
	valid := secureConfig(t, ca, cert, map[string]string{
		"node-1": fingerprint,
		"node-2": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	})
	if err := valid.Validate("node-1", members); err != nil {
		t.Fatalf("valid transport: %v", err)
	}
	duplicateLocalPin := *valid
	duplicateLocalPin.PeerCertificates = map[string]string{
		"node-1": fingerprint,
		"node-2": fingerprint,
	}
	if err := duplicateLocalPin.Validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("local certificate reused by another member err=%v, want %v", err, ErrTransportIdentity)
	}
	missingPin := *valid
	missingPin.PeerCertificates = map[string]string{"node-1": fingerprint}
	if err := missingPin.Validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("missing pin err=%v, want %v", err, ErrTransportIdentity)
	}
	missingCA := *valid
	missingCA.RootCAs = nil
	if err := missingCA.Validate("node-1", members); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("missing roots err=%v, want %v", err, ErrTransportIdentity)
	}
}

func TestSecureTransportValidateRejectsUnusableLocalCertificate(t *testing.T) {
	ca := newTestAuthority(t)
	cert, _ := ca.issue(t, "transport-local-certificate")
	otherCert, _ := ca.issue(t, "transport-other-key")
	var nilKey *ecdsa.PrivateKey
	tests := []struct {
		name   string
		change func(*tls.Certificate)
		want   string
	}{
		{"missing-key", func(c *tls.Certificate) { c.PrivateKey = nil }, "private key"},
		{"typed-nil-key", func(c *tls.Certificate) { c.PrivateKey = nilKey }, "private key"},
		{"wrong-key", func(c *tls.Certificate) { c.PrivateKey = otherCert.PrivateKey }, "do not match"},
		{"unsupported-key", func(c *tls.Certificate) { c.PrivateKey = struct{}{} }, "crypto.Signer"},
		{"malformed-leaf", func(c *tls.Certificate) { c.Certificate = [][]byte{{1}} }, "leaf certificate"},
		{"malformed-intermediate", func(c *tls.Certificate) {
			c.Certificate = append(append([][]byte(nil), c.Certificate...), []byte{1})
		}, "intermediate certificate"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			changed := cert
			test.change(&changed)
			cfg := secureConfig(t, ca, changed, map[string]string{"node-1": leafFingerprint(changed)})
			err := cfg.Validate("node-1", []Member{{ID: "node-1", Address: "127.0.0.1:1"}})
			if !errors.Is(err, ErrTransportIdentity) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("unusable local certificate err=%v, want %v containing %q", err, ErrTransportIdentity, test.want)
			}
		})
	}
}

func TestSecureTransportValidateKeepsPeerVerificationContract(t *testing.T) {
	localCA, peerCA := newTestAuthority(t), newTestAuthority(t)
	cert, fingerprint := localCA.issue(t, "transport-local-identity")
	cfg := secureConfig(t, peerCA, cert, map[string]string{"node-1": fingerprint})
	// ServerName and RootCAs describe the peer being dialed. They need not
	// authenticate the certificate this node presents to the peer.
	cfg.ServerName = "remote.example.invalid"
	if err := cfg.Validate("node-1", []Member{{ID: "node-1", Address: "127.0.0.1:1"}}); err != nil {
		t.Fatalf("local identity was checked against peer verification settings: %v", err)
	}
}

func secureConfig(t *testing.T, ca *testAuthority, cert tls.Certificate, pins map[string]string) *SecureTransport {
	t.Helper()
	return &SecureTransport{
		Certificate:      cert,
		RootCAs:          ca.pool,
		ServerName:       "127.0.0.1",
		PeerCertificates: pins,
		HandshakeTimeout: 2 * time.Second,
	}
}

// expectRejected completes a TLS handshake with a crafted hello and reports
// whether the server dropped the connection afterwards.
func expectRejected(t *testing.T, addr string, clientTLS *tls.Config, hello transportHello) error {
	t.Helper()
	raw, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return err
	}
	defer raw.Close()
	conn := tls.Client(raw, clientTLS)
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	if err := conn.Handshake(); err != nil {
		return err
	}
	frame, err := encodeTransportHello(hello)
	if err != nil {
		return err
	}
	if _, err := conn.Write(frame); err != nil {
		return err
	}
	// This server writes its complete hello before checking the incoming identity.
	// Malformed/truncated replies and timeouts do not prove identity rejection.
	if _, err := readTransportHelloFrame(conn); err != nil {
		return fmt.Errorf("read server hello: %w", err)
	}
	var reply [1]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
			return ErrTransportIdentity
		}
		return fmt.Errorf("wait for identity decision: %w", err)
	}
	if reply[0] != acceptedTestPeer {
		return fmt.Errorf("unexpected acceptance byte %x", reply[0])
	}
	return nil
}

// Change a real fingerprint without a random no-op when its prefix is 00.
func alteredTestFingerprint(t *testing.T, fingerprint string) string {
	t.Helper()
	data, err := hex.DecodeString(fingerprint)
	if err != nil || len(data) != sha256.Size {
		t.Fatalf("invalid fixture fingerprint %q: %v", fingerprint, err)
	}
	data[0] ^= 1
	return hex.EncodeToString(data)
}

func readTransportHelloFrame(conn net.Conn) (transportHello, error) {
	var zero transportHello
	header := make([]byte, len(transportHelloMagic)+4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return zero, err
	}
	if string(header[:len(transportHelloMagic)]) != transportHelloMagic {
		return zero, errors.New("bad magic")
	}
	length := int(binary.BigEndian.Uint32(header[len(transportHelloMagic):]))
	if length <= 0 || length > maxTransportHelloBytes {
		return zero, errors.New("bad length")
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return zero, err
	}
	if err := json.Unmarshal(payload, &zero); err != nil {
		return transportHello{}, err
	}
	return zero, nil
}

func TestSecureStreamInstallMembershipPlanUpdatesRoutesAndPins(t *testing.T) {
	ca := newTestAuthority(t)
	cert1, fp1 := ca.issue(t, "node-1")
	_, fp2 := ca.issue(t, "node-2")
	cert3, fp3 := ca.issue(t, "node-3")
	listener1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr1 := listener1.Addr().String()
	reserved2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr2 := reserved2.Addr().String()
	if err := reserved2.Close(); err != nil {
		t.Fatal(err)
	}
	listener3, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr3 := listener3.Addr().String()
	bootstrap := []Member{{ID: "node-1", Address: addr1}, {ID: "node-2", Address: addr2}}
	expanded := []Member{{ID: "node-1", Address: addr1}, {ID: "node-2", Address: addr2}, {ID: "node-3", Address: addr3}}
	pins1 := map[string]string{"node-1": fp1, "node-2": fp2}
	pins3 := map[string]string{"node-1": fp1, "node-2": fp2, "node-3": fp3}
	plan1, err := BuildMembershipPlan("cluster-a", "group-a", 1, nil, bootstrap, bootstrap, pins1)
	if err != nil {
		t.Fatal(err)
	}
	plan3, err := BuildMembershipPlan("cluster-a", "group-a", 2, &plan1, bootstrap, expanded, pins3)
	if err != nil {
		t.Fatal(err)
	}
	stream1, err := newSecureStreamFromListener(listener1, *secureConfig(t, ca, cert1, pins1),
		addr1, bootstrap, "node-1", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream1.Close()
	stream3, err := newSecureStreamFromListener(listener3, *secureConfig(t, ca, cert3, pins3),
		addr3, expanded, "node-3", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream3.Close()
	if _, err := stream1.Dial(raft.ServerAddress(addr3), time.Second); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("dialing unplanned node-3 err=%v, want %v", err, ErrTransportIdentity)
	}
	if err := stream1.installMembershipPlan(plan3); err != nil {
		t.Fatalf("install plan: %v", err)
	}
	accepted := make(chan error, 1)
	go func() {
		conn, err := stream3.Accept()
		if err != nil {
			accepted <- err
			return
		}
		accepted <- conn.Close()
	}()
	conn, err := stream1.Dial(raft.ServerAddress(addr3), 2*time.Second)
	if err != nil {
		t.Fatalf("dial after live plan install: %v", err)
	}
	_ = conn.Close()
	if err := <-accepted; err != nil {
		t.Fatalf("node-3 accept: %v", err)
	}
}

func TestSecureStreamPlanRemovalRetainsStillVotingPredecessorTransport(t *testing.T) {
	ca := newTestAuthority(t)
	cert1, fp1 := ca.issue(t, "transition-node-1")
	_, fp2 := ca.issue(t, "transition-node-2")
	cert3, fp3 := ca.issue(t, "transition-node-3")
	listener1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr1 := listener1.Addr().String()
	listener3, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr3 := listener3.Addr().String()
	bootstrap := []Member{
		{ID: "node-1", Address: addr1},
		{ID: "node-2", Address: "127.0.0.1:1"},
		{ID: "node-3", Address: addr3},
	}
	survivors := []Member{bootstrap[0], bootstrap[1]}
	pins := map[string]string{"node-1": fp1, "node-2": fp2, "node-3": fp3}
	survivorPins := map[string]string{"node-1": fp1, "node-2": fp2}
	plan1, err := BuildMembershipPlan("cluster-transition", "group-transition", 1, nil, bootstrap, bootstrap, pins)
	if err != nil {
		t.Fatal(err)
	}
	plan2, err := BuildMembershipPlan("cluster-transition", "group-transition", 2, &plan1, bootstrap, survivors, survivorPins)
	if err != nil {
		t.Fatal(err)
	}
	stream1, err := newSecureStreamFromListener(listener1, *secureConfig(t, ca, cert1, pins),
		addr1, bootstrap, "node-1", "cluster-transition", "group-transition", "inc-1", 1, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream1.Close()
	stream3, err := newSecureStreamFromListener(listener3, *secureConfig(t, ca, cert3, pins),
		addr3, bootstrap, "node-3", "cluster-transition", "group-transition", "inc-1", 1, 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream3.Close()

	if err := stream1.installMembershipPlan(plan2); err != nil {
		t.Fatalf("install removal plan: %v", err)
	}
	accept := func(stream *secureStream) <-chan error {
		accepted := make(chan error, 1)
		go func() {
			conn, err := stream.Accept()
			if err == nil {
				err = conn.Close()
			}
			accepted <- err
		}()
		return accepted
	}

	// The successor still lists node-3 as PreviousMembers and Raft has not yet
	// committed RemoveServer. Both directions must remain usable for quorum and
	// leadership transfer. The inbound direction is the production TimeoutNow
	// path that a live old leader uses to signal its successor.
	accepted3 := accept(stream3)
	conn, err := stream1.Dial(raft.ServerAddress(addr3), 2*time.Second)
	if err != nil {
		t.Fatalf("successor dial of still-voting predecessor: %v", err)
	}
	_ = conn.Close()
	if err := <-accepted3; err != nil {
		t.Fatalf("predecessor accept: %v", err)
	}

	accepted1 := accept(stream1)
	conn, err = stream3.Dial(raft.ServerAddress(addr1), 2*time.Second)
	if err != nil {
		t.Fatalf("still-voting predecessor dial of successor: %v", err)
	}
	_ = conn.Close()
	select {
	case err := <-accepted1:
		if err != nil {
			t.Fatalf("successor accept of still-voting predecessor: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("successor rejected the still-voting predecessor before RemoveServer committed")
	}
}

func TestSecureStreamAcceptsPinnedMembers(t *testing.T) {
	ca := newTestAuthority(t)
	cert1, fp1 := ca.issue(t, "node-1")
	cert2, fp2 := ca.issue(t, "node-2")
	// Bind the client listener first so the member table carries its real
	// address; the transport refuses to start for a non-member advertise.
	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr1 := clientListener.Addr().String()
	// Reserve node-2's address by listening, then hand the listener to the
	// secure stream.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr2 := listener.Addr().String()
	members := []Member{{ID: "node-1", Address: addr1}, {ID: "node-2", Address: addr2}}
	pins := map[string]string{"node-1": fp1, "node-2": fp2}
	server, err := newSecureStreamFromListener(listener, *secureConfig(t, ca, cert2, pins), addr2, members,
		"node-2", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	clientStream, err := newSecureStreamFromListener(clientListener, *secureConfig(t, ca, cert1, pins),
		addr1, members, "node-1", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer clientStream.Close()

	accepted := make(chan error, 1)
	go func() {
		conn, err := server.Accept()
		if err != nil {
			accepted <- err
			return
		}
		accepted <- conn.Close()
	}()
	conn, err := clientStream.Dial(raft.ServerAddress(addr2), 2*time.Second)
	if err != nil {
		t.Fatalf("authenticated dial: %v", err)
	}
	_ = conn.Close()
	if err := <-accepted; err != nil {
		t.Fatalf("server accept: %v", err)
	}
}

func TestSecureStreamRejectsForeignClusterAndUnpinnedCertificates(t *testing.T) {
	ca := newTestAuthority(t)
	cert1, fp1 := ca.issue(t, "node-1")
	cert2, fp2 := ca.issue(t, "node-2")
	_, fp3 := ca.issue(t, "node-3")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	members := []Member{{ID: "node-1", Address: "127.0.0.1:9"}, {ID: "node-2", Address: addr}, {ID: "node-3", Address: "127.0.0.1:10"}}
	pins := map[string]string{"node-1": fp1, "node-2": fp2, "node-3": fp3}
	server, err := newSecureStreamFromListener(listener, *secureConfig(t, ca, cert2, pins), addr, members,
		"node-2", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	serveRejections(t, server)

	clientTLS := &tls.Config{
		Certificates:       []tls.Certificate{cert1},
		RootCAs:            ca.pool,
		ServerName:         "127.0.0.1",
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: false,
	}
	base := transportHello{
		Format: transportHelloFormat, Version: transportHelloVersion,
		ClusterID: "cluster-a", GroupID: "group-a", Generation: 3, Epoch: 9,
		Incarnation: "inc-1", NodeID: "node-1", CertFingerprint: fp1,
	}
	if err := expectRejected(t, addr, clientTLS, base); err != nil {
		t.Fatalf("baseline member handshake rejected: %v", err)
	}

	foreign := base
	foreign.ClusterID = "cluster-b"
	if err := expectRejected(t, addr, clientTLS, foreign); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("foreign cluster was not rejected: %v", err)
	}
	foreignGroup := base
	foreignGroup.GroupID = "group-b"
	if err := expectRejected(t, addr, clientTLS, foreignGroup); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("foreign group was not rejected: %v", err)
	}
	foreignIncarnation := base
	foreignIncarnation.Incarnation = "inc-foreign"
	if err := expectRejected(t, addr, clientTLS, foreignIncarnation); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("foreign incarnation was not rejected: %v", err)
	}
	impostor := base
	impostor.NodeID = "node-9"
	if err := expectRejected(t, addr, clientTLS, impostor); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("non-member identity was not rejected: %v", err)
	}
	spoofed := base
	spoofed.NodeID = "node-3"
	spoofed.CertFingerprint = fp3
	if err := expectRejected(t, addr, clientTLS, spoofed); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("pinned-certificate mismatch was not rejected: %v", err)
	}
	pinnedWrong := base
	pinnedWrong.CertFingerprint = alteredTestFingerprint(t, fp1)
	if err := expectRejected(t, addr, clientTLS, pinnedWrong); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("handshake fingerprint mismatch was not rejected: %v", err)
	}

	otherCA := newTestAuthority(t)
	foreignCert, _ := otherCA.issue(t, "node-1")
	foreignTLS := &tls.Config{
		Certificates: []tls.Certificate{foreignCert},
		RootCAs:      ca.pool,
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	}
	if err := expectRejected(t, addr, foreignTLS, base); err == nil {
		t.Fatal("certificate from another CA was accepted")
	}

	plain, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = plain.Write([]byte("GET / HTTP/1.1\r\n\r\n"))
	_ = plain.Close()
	// The listener must survive the plaintext probe.
	if err := expectRejected(t, addr, clientTLS, base); err != nil {
		t.Fatalf("listener stopped serving after plaintext probe: %v", err)
	}
}

const acceptedTestPeer = byte(0xa5)

// The sentinel is written only after real Accept completes static identity
// verification. The test owns every accepted connection and joins this loop.
func serveRejections(t *testing.T, server *secureStream) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := server.Accept()
			if err != nil {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_, _ = conn.Write([]byte{acceptedTestPeer})
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = server.Close()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("rejection accept loop did not exit")
		}
	})
}
