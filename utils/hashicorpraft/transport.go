package hashicorpraft

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"sync"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

// ErrTransportIdentity reports an authenticated-transport failure: TLS
// verification, static-member binding, cluster/group identity mismatch, or a
// malformed handshake. It is deliberately distinct from an ordinary network
// error so callers can fail closed instead of retrying a plaintext fallback.
var ErrTransportIdentity = errors.New("hashicorpraft: raft transport identity rejected")

const (
	transportHelloFormat       = "compactfs-hashicorp-raft-transport"
	transportHelloVersion      = uint32(1)
	transportHelloMagic        = "CPFS-RFT1"
	maxTransportHelloBytes     = 4096
	defaultHandshakeTimeout    = 5 * time.Second
	minimumTLSVersion          = tls.VersionTLS12
	transportFingerprintLength = sha256.Size
)

// SecureTransport describes the mutual-TLS identity a Node uses for Raft
// connections. The deployment owns certificate issuance and rotation; this
// package deliberately does not invent a private PKI. All four fields are
// required when the option is set:
//
//   - Certificate is the node's own certificate chain.
//   - RootCAs verifies the peer chain (both directions).
//   - ServerName is the expected DNS/IP SAN when dialing.
//   - PeerCertificates maps every static member's node ID to the lowercase hex
//     SHA-256 of that member's leaf certificate DER bytes.
//
// The handshake additionally binds the TLS-verified leaf certificate to the
// static cluster/group/generation identity, so a valid certificate for another
// cluster is rejected even when it chains to the same CA.
type SecureTransport struct {
	Certificate      tls.Certificate
	RootCAs          *x509.CertPool
	ServerName       string
	PeerCertificates map[string]string
	HandshakeTimeout time.Duration
	// Listen optionally supplies the TCP listener; nil uses net.Listen. A
	// returned listener transfers to the transport, which closes it on setup
	// failure (including a simultaneous error) or when the transport closes.
	Listen func(network, address string) (net.Listener, error) `json:"-"`
}

// Validate checks that this transport has a complete local identity and a
// certificate pin for every static member. Open repeats the check immediately
// before listening; exposing it lets an owner reject an unplayable persisted
// configuration before publishing an engine marker.
func (s SecureTransport) Validate(localNodeID string, members []Member) error {
	return s.validate(localNodeID, members)
}

func (s SecureTransport) validate(localNodeID string, members []Member) error {
	if len(s.Certificate.Certificate) == 0 {
		return fmt.Errorf("%w: missing local certificate", ErrTransportIdentity)
	}
	if err := validateLocalCertificate(s.Certificate); err != nil {
		return err
	}
	if s.RootCAs == nil {
		return fmt.Errorf("%w: missing root CAs", ErrTransportIdentity)
	}
	if strings.TrimSpace(s.ServerName) == "" {
		return fmt.Errorf("%w: missing server name", ErrTransportIdentity)
	}
	if len(s.PeerCertificates) != len(members) {
		return fmt.Errorf("%w: peer fingerprint table has %d entries for %d static members",
			ErrTransportIdentity, len(s.PeerCertificates), len(members))
	}
	localFingerprint := leafFingerprint(s.Certificate)
	seen := make(map[string]string, len(s.PeerCertificates))
	// The local certificate is one of the static member pins too. Keep it in
	// the duplicate set before scanning remote members; otherwise another
	// member could reuse the local leaf certificate and pass validation.
	seen[localFingerprint] = localNodeID
	for _, member := range members {
		fingerprint, ok := s.PeerCertificates[member.ID]
		if !ok {
			return fmt.Errorf("%w: member %q has no pinned certificate", ErrTransportIdentity, member.ID)
		}
		normalized, err := normalizeFingerprint(fingerprint)
		if err != nil {
			return fmt.Errorf("%w: member %q: %v", ErrTransportIdentity, member.ID, err)
		}
		if member.ID == localNodeID {
			if normalized != localFingerprint {
				return fmt.Errorf("%w: local certificate does not match the pinned fingerprint for %q",
					ErrTransportIdentity, localNodeID)
			}
			continue
		}
		if other, exists := seen[normalized]; exists {
			return fmt.Errorf("%w: members %q and %q pin the same certificate",
				ErrTransportIdentity, other, member.ID)
		}
		seen[normalized] = member.ID
	}
	if s.HandshakeTimeout < 0 || s.HandshakeTimeout > time.Minute {
		return fmt.Errorf("%w: handshake timeout %s is outside (0, 1m]", ErrTransportIdentity, s.HandshakeTimeout)
	}
	return nil
}

// validateLocalCertificate checks the local material that TLS would otherwise
// reject only after an engine marker has been published. RootCAs and ServerName
// describe the remote peer; they must not be used to authenticate our own
// certificate here. Chain trust, hostname, expiry and usages remain part of the
// existing peer TLS handshake.
func validateLocalCertificate(cert tls.Certificate) error {
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return fmt.Errorf("%w: parse local leaf certificate: %v", ErrTransportIdentity, err)
	}
	for index, der := range cert.Certificate[1:] {
		if _, err := x509.ParseCertificate(der); err != nil {
			return fmt.Errorf("%w: parse local intermediate certificate %d: %v", ErrTransportIdentity, index, err)
		}
	}
	key := reflect.ValueOf(cert.PrivateKey)
	if !key.IsValid() {
		return fmt.Errorf("%w: missing local private key", ErrTransportIdentity)
	}
	switch key.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		if key.IsNil() {
			return fmt.Errorf("%w: missing local private key", ErrTransportIdentity)
		}
	}
	signer, ok := cert.PrivateKey.(crypto.Signer)
	if !ok {
		return fmt.Errorf("%w: local private key does not implement crypto.Signer", ErrTransportIdentity)
	}
	leafPublic, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	if err != nil {
		return fmt.Errorf("%w: marshal local certificate key: %v", ErrTransportIdentity, err)
	}
	privatePublic, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil {
		return fmt.Errorf("%w: marshal local private key: %v", ErrTransportIdentity, err)
	}
	if !bytes.Equal(leafPublic, privatePublic) {
		return fmt.Errorf("%w: local certificate and private key do not match", ErrTransportIdentity)
	}
	return nil
}

func leafFingerprint(cert tls.Certificate) string {
	if len(cert.Certificate) == 0 {
		return ""
	}
	sum := sha256.Sum256(cert.Certificate[0])
	return hex.EncodeToString(sum[:])
}

func normalizeFingerprint(value string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(value))
	raw, err := hex.DecodeString(trimmed)
	if err != nil {
		return "", fmt.Errorf("certificate fingerprint is not hex: %w", err)
	}
	if len(raw) != transportFingerprintLength {
		return "", fmt.Errorf("certificate fingerprint is %d bytes, want %d", len(raw), transportFingerprintLength)
	}
	return trimmed, nil
}

type transportHello struct {
	Format          string `json:"format"`
	Version         uint32 `json:"version"`
	ClusterID       string `json:"cluster_id"`
	GroupID         string `json:"group_id"`
	Generation      uint64 `json:"generation"`
	Epoch           uint64 `json:"epoch"`
	Incarnation     string `json:"incarnation"`
	NodeID          string `json:"node_id"`
	CertFingerprint string `json:"cert_fingerprint"`
}

type secureStream struct {
	net.Listener

	localNodeID string
	clusterID   string
	groupID     string
	generation  uint64
	epoch       uint64
	incarnation string

	localHello []byte
	serverTLS  *tls.Config
	clientTLS  *tls.Config

	membersByID  map[string]Member
	memberByAddr map[string]string
	pinned       map[string]string
	capabilities []Capability

	membershipMu     sync.RWMutex
	handshakeTimeout time.Duration
	logger           hclog.Logger
}

func newSecureStream(cfg SecureTransport, bind, advertise string, members []Member,
	localNodeID, clusterID, groupID, incarnation string, generation, epoch uint64,
	logger hclog.Logger) (*secureStream, error) {
	listen := cfg.Listen
	if listen == nil {
		listen = net.Listen
	}
	raw, err := listen("tcp", bind)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, err
	}
	if raw == nil {
		return nil, errors.New("hashicorpraft: listener factory returned nil listener")
	}
	return newSecureStreamFromListener(raw, cfg, advertise, members, localNodeID, clusterID,
		groupID, incarnation, generation, epoch, logger)
}

func newSecureStreamFromListener(listener net.Listener, cfg SecureTransport, advertise string,
	members []Member, localNodeID, clusterID, groupID, incarnation string, generation, epoch uint64,
	logger hclog.Logger) (*secureStream, error) {
	if logger == nil {
		logger = hclog.New(&hclog.LoggerOptions{Name: "hashicorpraft-transport", Level: hclog.Error, Output: io.Discard})
	}
	if cfg.HandshakeTimeout == 0 {
		cfg.HandshakeTimeout = defaultHandshakeTimeout
	}
	if err := cfg.validate(localNodeID, members); err != nil {
		_ = listener.Close()
		return nil, err
	}
	if !hasMember(members, localNodeID, advertise) {
		_ = listener.Close()
		return nil, fmt.Errorf("%w: local node %q at %q is not a static member", ErrTransportIdentity, localNodeID, advertise)
	}
	hello := transportHello{
		Format:          transportHelloFormat,
		Version:         transportHelloVersion,
		ClusterID:       clusterID,
		GroupID:         groupID,
		Generation:      generation,
		Epoch:           epoch,
		Incarnation:     incarnation,
		NodeID:          localNodeID,
		CertFingerprint: leafFingerprint(cfg.Certificate),
	}
	encoded, err := encodeTransportHello(hello)
	if err != nil {
		_ = listener.Close()
		return nil, err
	}
	membersByID := make(map[string]Member, len(members))
	memberByAddr := make(map[string]string, len(members))
	for _, member := range members {
		membersByID[member.ID] = member
		memberByAddr[member.Address] = member.ID
	}
	pinned := make(map[string]string, len(cfg.PeerCertificates))
	for id, fingerprint := range cfg.PeerCertificates {
		normalized, err := normalizeFingerprint(fingerprint)
		if err != nil {
			_ = listener.Close()
			return nil, fmt.Errorf("%w: member %q: %v", ErrTransportIdentity, id, err)
		}
		pinned[id] = normalized
	}
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{cfg.Certificate},
		ClientCAs:    cfg.RootCAs,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   minimumTLSVersion,
	}
	clientTLS := &tls.Config{
		Certificates:       []tls.Certificate{cfg.Certificate},
		RootCAs:            cfg.RootCAs,
		ServerName:         cfg.ServerName,
		MinVersion:         minimumTLSVersion,
		InsecureSkipVerify: false,
	}
	return &secureStream{
		Listener:         listener,
		localNodeID:      localNodeID,
		clusterID:        clusterID,
		groupID:          groupID,
		generation:       generation,
		epoch:            epoch,
		incarnation:      incarnation,
		localHello:       encoded,
		serverTLS:        serverTLS,
		clientTLS:        clientTLS,
		membersByID:      membersByID,
		memberByAddr:     memberByAddr,
		pinned:           pinned,
		handshakeTimeout: cfg.HandshakeTimeout,
		logger:           logger,
	}, nil
}

// installMembershipPlan atomically replaces the live peer-id/address/pin
// tables. TLS configuration itself remains immutable; every new connection is
// authenticated against the current table in verifyPeer. The local certificate
// must remain pinned for this node, and every planned remote member must have a
// distinct valid fingerprint.
func (s *secureStream) installMembershipPlan(plan MembershipPlan) error {
	members := plan.members()
	if len(members) == 0 {
		return fmt.Errorf("%w: membership plan has no members", ErrTransportIdentity)
	}
	if len(plan.PeerCertificates) != len(members) {
		return fmt.Errorf("%w: membership plan pins %d certificates for %d members",
			ErrTransportIdentity, len(plan.PeerCertificates), len(members))
	}
	localPin, ok := plan.PeerCertificates[s.localNodeID]
	if !ok {
		return fmt.Errorf("%w: membership plan has no local certificate pin for %q",
			ErrTransportIdentity, s.localNodeID)
	}
	normalizedLocal, err := normalizeFingerprint(localPin)
	if err != nil {
		return fmt.Errorf("%w: local pin: %v", ErrTransportIdentity, err)
	}
	if len(s.clientTLS.Certificates) == 0 || normalizedLocal != leafFingerprint(s.clientTLS.Certificates[0]) {
		return fmt.Errorf("%w: membership plan local certificate pin does not match the running certificate",
			ErrTransportIdentity)
	}
	membersByID := make(map[string]Member, len(members))
	memberByAddr := make(map[string]string, len(members))
	pinned := make(map[string]string, len(members))
	seen := make(map[string]string, len(members))
	for _, member := range members {
		fingerprint, ok := plan.PeerCertificates[member.ID]
		if !ok {
			return fmt.Errorf("%w: member %q has no pinned certificate", ErrTransportIdentity, member.ID)
		}
		normalized, err := normalizeFingerprint(fingerprint)
		if err != nil {
			return fmt.Errorf("%w: member %q: %v", ErrTransportIdentity, member.ID, err)
		}
		if other, exists := seen[normalized]; exists {
			return fmt.Errorf("%w: members %q and %q pin the same certificate",
				ErrTransportIdentity, other, member.ID)
		}
		seen[normalized] = member.ID
		membersByID[member.ID] = member
		memberByAddr[member.Address] = member.ID
		pinned[member.ID] = normalized
	}
	s.membershipMu.Lock()
	s.membersByID = membersByID
	s.memberByAddr = memberByAddr
	s.pinned = pinned
	s.membershipMu.Unlock()
	return nil
}

// Accept performs a mutual-TLS handshake and the static-identity exchange. An
// unauthenticated peer is logged and dropped; the listener keeps serving so one
// hostile connection cannot stop elections.
func (s *secureStream) Accept() (net.Conn, error) {
	for {
		raw, err := s.Listener.Accept()
		if err != nil {
			return nil, err
		}
		conn, err := s.handshakeIncoming(raw)
		if err != nil {
			s.logger.Warn("rejected raft transport peer", "remote", raw.RemoteAddr().String(), "error", err)
			_ = raw.Close()
			continue
		}
		// Leave the connection to NetworkTransport immediately. The first Read
		// performs the additive capability demultiplexing, so an authenticated
		// peer that closes before its first Raft byte cannot stall Accept.
		return &capabilityConn{Conn: conn, stream: s}, nil
	}
}

// capabilityConn preserves the first Raft byte while reserving one byte for
// an additive capability request. The probe is consumed only when the first
// byte is the marker; ordinary Raft traffic is returned unchanged.
type capabilityConn struct {
	net.Conn
	stream *secureStream

	once     sync.Once
	prefix   []byte
	firstErr error
}

func (c *capabilityConn) initialize() {
	c.once.Do(func() {
		var first [1]byte
		if _, err := io.ReadFull(c.Conn, first[:]); err != nil {
			c.firstErr = err
			return
		}
		if first[0] == capabilityFrameMarker {
			if err := c.stream.handleCapabilityProbe(c.Conn); err != nil {
				c.stream.logger.Warn("rejected hashicorp capability probe", "remote", c.Conn.RemoteAddr().String(), "error", err)
				c.firstErr = err
			} else {
				c.firstErr = io.EOF
			}
			_ = c.Conn.Close()
			return
		}
		c.prefix = []byte{first[0]}
	})
}

func (c *capabilityConn) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.initialize()
	if len(c.prefix) != 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	if c.firstErr != nil {
		return 0, c.firstErr
	}
	return c.Conn.Read(p)
}

func (s *secureStream) handshakeIncoming(raw net.Conn) (net.Conn, error) {
	conn := tls.Server(raw, s.serverTLS.Clone())
	deadline := time.Now().Add(s.handshakeTimeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if err := conn.Handshake(); err != nil {
		return nil, fmt.Errorf("%w: TLS handshake: %v", ErrTransportIdentity, err)
	}
	hello, err := exchangeTransportHello(conn, s.localHello, s.handshakeTimeout)
	if err != nil {
		return nil, err
	}
	if err := s.verifyPeer(conn, hello, ""); err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return nil, err
	}
	return conn, nil
}

// Dial connects to a static member address, verifies the peer certificate and
// then proves the peer's cluster/group identity before handing the stream to
// raft. It never falls back to plaintext.
func (s *secureStream) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	s.membershipMu.RLock()
	wantNodeID, ok := s.memberByAddr[string(address)]
	s.membershipMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q is not a static member address", ErrTransportIdentity, address)
	}
	if wantNodeID == s.localNodeID {
		return nil, fmt.Errorf("%w: refusing to dial the local member %q", ErrTransportIdentity, wantNodeID)
	}
	if timeout <= 0 || timeout > s.handshakeTimeout {
		timeout = s.handshakeTimeout
	}
	deadline := time.Now().Add(timeout)
	dialer := &net.Dialer{Timeout: timeout}
	raw, err := dialer.Dial("tcp", string(address))
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, s.clientTLS.Clone())
	if err := conn.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return nil, err
	}
	if err := conn.Handshake(); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("%w: TLS handshake with %q: %v", ErrTransportIdentity, address, err)
	}
	hello, err := exchangeTransportHello(conn, s.localHello, s.handshakeTimeout)
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	if err := s.verifyPeer(conn, hello, wantNodeID); err != nil {
		_ = raw.Close()
		return nil, err
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = raw.Close()
		return nil, err
	}
	return conn, nil
}

func (s *secureStream) verifyPeer(conn *tls.Conn, hello transportHello, wantNodeID string) error {
	if hello.Format != transportHelloFormat || hello.Version != transportHelloVersion {
		return fmt.Errorf("%w: unsupported handshake %q v%d", ErrTransportIdentity, hello.Format, hello.Version)
	}
	if hello.ClusterID != s.clusterID || hello.GroupID != s.groupID ||
		hello.Generation != s.generation || hello.Epoch != s.epoch ||
		hello.Incarnation != s.incarnation {
		return fmt.Errorf("%w: peer cluster/group/incarnation identity %q/%q/%q/%d/%d does not match local %q/%q/%q/%d/%d",
			ErrTransportIdentity, hello.ClusterID, hello.GroupID, hello.Incarnation, hello.Generation, hello.Epoch,
			s.clusterID, s.groupID, s.incarnation, s.generation, s.epoch)
	}
	if hello.NodeID == s.localNodeID {
		return fmt.Errorf("%w: peer claimed the local node id %q", ErrTransportIdentity, hello.NodeID)
	}
	s.membershipMu.RLock()
	_, memberOK := s.membersByID[hello.NodeID]
	pinned, pinOK := s.pinned[hello.NodeID]
	s.membershipMu.RUnlock()
	if !memberOK {
		return fmt.Errorf("%w: node %q is not a static member", ErrTransportIdentity, hello.NodeID)
	}
	if wantNodeID != "" && hello.NodeID != wantNodeID {
		return fmt.Errorf("%w: dialed member %q answered as %q", ErrTransportIdentity, wantNodeID, hello.NodeID)
	}
	state := conn.ConnectionState()
	if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
		return fmt.Errorf("%w: peer presented no verified certificate chain", ErrTransportIdentity)
	}
	sum := sha256.Sum256(state.VerifiedChains[0][0].Raw)
	fingerprint := hex.EncodeToString(sum[:])
	if fingerprint != hello.CertFingerprint {
		return fmt.Errorf("%w: handshake certificate fingerprint does not match the TLS chain", ErrTransportIdentity)
	}
	if !pinOK || pinned != fingerprint {
		return fmt.Errorf("%w: certificate for %q is not the pinned member certificate", ErrTransportIdentity, hello.NodeID)
	}
	if hello.Incarnation == "" {
		return fmt.Errorf("%w: peer omitted its incarnation", ErrTransportIdentity)
	}
	return nil
}

func encodeTransportHello(hello transportHello) ([]byte, error) {
	payload, err := json.Marshal(hello)
	if err != nil {
		return nil, err
	}
	if len(payload) > maxTransportHelloBytes {
		return nil, fmt.Errorf("%w: handshake is %d bytes", ErrTransportIdentity, len(payload))
	}
	frame := make([]byte, len(transportHelloMagic)+4+len(payload))
	copy(frame, transportHelloMagic)
	binary.BigEndian.PutUint32(frame[len(transportHelloMagic):], uint32(len(payload)))
	copy(frame[len(transportHelloMagic)+4:], payload)
	return frame, nil
}

// exchangeTransportHello writes the local hello and reads the peer's. Both
// sides write before reading, so a small frame cannot deadlock the handshake.
func exchangeTransportHello(conn net.Conn, local []byte, timeout time.Duration) (transportHello, error) {
	var zero transportHello
	if timeout <= 0 {
		timeout = defaultHandshakeTimeout
	}
	_ = conn.SetWriteDeadline(time.Now().Add(timeout))
	if _, err := conn.Write(local); err != nil {
		return zero, fmt.Errorf("%w: write handshake: %v", ErrTransportIdentity, err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	header := make([]byte, len(transportHelloMagic)+4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return zero, fmt.Errorf("%w: read handshake header: %v", ErrTransportIdentity, err)
	}
	if string(header[:len(transportHelloMagic)]) != transportHelloMagic {
		return zero, fmt.Errorf("%w: bad handshake magic", ErrTransportIdentity)
	}
	length := binary.BigEndian.Uint32(header[len(transportHelloMagic):])
	if length == 0 || length > maxTransportHelloBytes {
		return zero, fmt.Errorf("%w: handshake length %d", ErrTransportIdentity, length)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return zero, fmt.Errorf("%w: read handshake body: %v", ErrTransportIdentity, err)
	}
	decoder := json.NewDecoder(strings.NewReader(string(payload)))
	decoder.DisallowUnknownFields()
	var hello transportHello
	if err := decoder.Decode(&hello); err != nil {
		return zero, fmt.Errorf("%w: decode handshake: %v", ErrTransportIdentity, err)
	}
	if decoder.More() {
		return zero, fmt.Errorf("%w: trailing handshake data", ErrTransportIdentity)
	}
	return hello, nil
}

// newTransport builds the raft NetworkTransport used by Start. A configured
// SecureTransport is mandatory to construct the TLS stream; there is no
// fallback to NewTCPTransport once the option is present.
func newTransport(bind, advertise string, opts Options, logger hclog.Logger) (*raft.NetworkTransport, *secureStream, error) {
	if opts.SecureTransport == nil {
		advertiseAddr, err := net.ResolveTCPAddr("tcp", advertise)
		if err != nil {
			return nil, nil, fmt.Errorf("hashicorpraft: resolve advertise address: %w", err)
		}
		trans, err := raft.NewTCPTransportWithLogger(bind, advertiseAddr, defaultMaxPool, defaultTCPTimeout, logger)
		return trans, nil, err
	}
	secure := *opts.SecureTransport
	members := opts.Members
	if opts.Membership != nil {
		members = opts.Membership.members()
		if len(opts.Membership.PeerCertificates) != 0 {
			secure.PeerCertificates = opts.Membership.PeerCertificates
		}
	}
	stream, err := newSecureStream(secure, bind, advertise, members,
		opts.NodeID, opts.ClusterID, opts.GroupID, opts.Incarnation, opts.Generation, opts.Epoch, logger)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: open authenticated transport: %v", ErrTransportIdentity, err)
	}
	stream.capabilities = cloneCapabilities(opts.Capabilities)
	return raft.NewNetworkTransportWithLogger(stream, defaultMaxPool, defaultTCPTimeout, logger), stream, nil
}

var _ raft.StreamLayer = (*secureStream)(nil)
