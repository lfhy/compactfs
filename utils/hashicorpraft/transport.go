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
	"sync/atomic"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

// ErrTransportIdentity reports an authenticated-transport failure: TLS
// verification, static-member binding, cluster/group identity mismatch, or a
// malformed handshake. It is deliberately distinct from an ordinary network
// error so callers can fail closed instead of retrying a plaintext fallback.
var ErrTransportIdentity = errors.New("hashicorpraft: raft transport identity rejected")

// Local certificate installation errors. Callers of Node.InstallLocalCertificate
// can classify refusals without consulting logs. A successful install is always
// preceded by a plan whose local pin set contains both the running and the new
// fingerprint; the old certificate therefore remains usable on every peer until
// a later plan removes its pin.
var (
	ErrCertificateRotation     = errors.New("hashicorpraft: local certificate rotation rejected")
	ErrCertificatePlanMismatch = errors.New("hashicorpraft: certificate plan does not match the live plan")
	ErrCertificateNotPinned    = errors.New("hashicorpraft: certificate fingerprint is not pinned")
	ErrCertificateMaterial     = errors.New("hashicorpraft: local certificate material is invalid")
)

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
//     SHA-256 of that member's leaf certificate DER bytes. PeerCertificateSets
//     is its rotation-aware alternative: each member has a non-empty set and a
//     handshake is accepted for any fingerprint in that member's set. Exactly
//     one of the two tables may be populated.
//
// The handshake additionally binds the TLS-verified leaf certificate to the
// static cluster/group/generation identity, so a valid certificate for another
// cluster is rejected even when it chains to the same CA.
type SecureTransport struct {
	Certificate         tls.Certificate
	RootCAs             *x509.CertPool
	ServerName          string
	PeerCertificates    map[string]string
	PeerCertificateSets map[string][]string
	HandshakeTimeout    time.Duration
	// Listen optionally supplies the TCP listener; nil uses net.Listen. A
	// returned listener transfers to the transport, which closes it on setup
	// failure (including a simultaneous error) or when the transport closes.
	Listen func(network, address string) (net.Listener, error) `json:"-"`
}

// certificateSets returns the normalized per-member pin table, rejecting a
// transport that ambiguously supplies both the legacy and set forms.
func (s SecureTransport) certificateSets() (map[string][]string, error) {
	if len(s.PeerCertificates) != 0 && len(s.PeerCertificateSets) != 0 {
		return nil, errors.New("both PeerCertificates and PeerCertificateSets are populated")
	}
	if len(s.PeerCertificateSets) != 0 {
		sets := make(map[string][]string, len(s.PeerCertificateSets))
		for id, values := range s.PeerCertificateSets {
			normalized, err := normalizeCertificateFingerprintSet(values)
			if err != nil {
				return nil, fmt.Errorf("member %q: %v", id, err)
			}
			sets[id] = normalized
		}
		return sets, nil
	}
	if len(s.PeerCertificates) != 0 {
		sets := make(map[string][]string, len(s.PeerCertificates))
		for id, value := range s.PeerCertificates {
			fingerprint, err := normalizeFingerprint(value)
			if err != nil {
				return nil, fmt.Errorf("member %q: %v", id, err)
			}
			sets[id] = []string{fingerprint}
		}
		return sets, nil
	}
	return nil, nil
}

// applyMembershipPlanPins makes a plan's authoritative pin table override the
// underlying transport table. Version 1 keeps the legacy single-pin map;
// version 2 replaces it with per-member sets.
func applyMembershipPlanPins(secure *SecureTransport, plan MembershipPlan) {
	if !plan.HasCertificatePins() {
		return
	}
	sets := plan.effectiveCertificateSets()
	if plan.Version == membershipPlanVersionV2 {
		secure.PeerCertificates = nil
		secure.PeerCertificateSets = sets
		return
	}
	pins := make(map[string]string, len(sets))
	for id, set := range sets {
		if len(set) != 0 {
			pins[id] = set[0]
		}
	}
	secure.PeerCertificates = pins
	secure.PeerCertificateSets = nil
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
	sets, err := s.certificateSets()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrTransportIdentity, err)
	}
	if len(sets) != len(members) {
		return fmt.Errorf("%w: peer fingerprint table has %d entries for %d static members",
			ErrTransportIdentity, len(sets), len(members))
	}
	localFingerprint := leafFingerprint(s.Certificate)
	seen := make(map[string]string, len(members))
	for _, member := range members {
		set, ok := sets[member.ID]
		if !ok {
			return fmt.Errorf("%w: member %q has no pinned certificate", ErrTransportIdentity, member.ID)
		}
		if len(set) == 0 {
			return fmt.Errorf("%w: member %q has an empty certificate pin set", ErrTransportIdentity, member.ID)
		}
		if member.ID == localNodeID && !containsFingerprint(set, localFingerprint) {
			return fmt.Errorf("%w: local certificate does not match the pinned certificate set for %q",
				ErrTransportIdentity, localNodeID)
		}
		for _, fingerprint := range set {
			if other, exists := seen[fingerprint]; exists {
				return fmt.Errorf("%w: members %q and %q pin the same certificate",
					ErrTransportIdentity, other, member.ID)
			}
			seen[fingerprint] = member.ID
		}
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
	if len(cert.Certificate) == 0 {
		return fmt.Errorf("%w: missing local certificate", ErrTransportIdentity)
	}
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

type localTLSIdentity struct {
	cert        tls.Certificate
	fingerprint string
	hello       []byte
}

type secureStream struct {
	net.Listener

	localNodeID string
	clusterID   string
	groupID     string
	generation  uint64
	epoch       uint64
	incarnation string

	local     atomic.Pointer[localTLSIdentity]
	serverTLS *tls.Config
	clientTLS *tls.Config

	membersByID  map[string]Member
	memberByAddr map[string]string
	pinned       map[string]map[string]struct{}
	// transitionMembers keeps the immediately preceding voters reachable while
	// a successor plan has been installed but its corresponding RemoveServer has
	// not committed yet. Raft still uses those members for quorum and leadership
	// transfer, so dropping their transport identity at plan-install time can
	// strand a live leader. A fresh process starts with Members only; the
	// transition table is reconstructed solely from the live predecessor.
	transitionMembersByID  map[string]Member
	transitionMemberByAddr map[string]string
	transitionPinned       map[string]map[string]struct{}
	capabilities           []Capability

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
	pinned := make(map[string]map[string]struct{}, len(members))
	sets, err := cfg.certificateSets()
	if err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("%w: %v", ErrTransportIdentity, err)
	}
	for id, set := range sets {
		allowed := make(map[string]struct{}, len(set))
		for _, fingerprint := range set {
			allowed[fingerprint] = struct{}{}
		}
		pinned[id] = allowed
	}
	membersByID := make(map[string]Member, len(members))
	memberByAddr := make(map[string]string, len(members))
	for _, member := range members {
		membersByID[member.ID] = member
		memberByAddr[member.Address] = member.ID
	}
	stream := &secureStream{
		Listener:               listener,
		localNodeID:            localNodeID,
		clusterID:              clusterID,
		groupID:                groupID,
		generation:             generation,
		epoch:                  epoch,
		incarnation:            incarnation,
		serverTLS:              nil,
		clientTLS:              nil,
		capabilities:           nil,
		membersByID:            membersByID,
		memberByAddr:           memberByAddr,
		pinned:                 pinned,
		transitionMembersByID:  make(map[string]Member),
		transitionMemberByAddr: make(map[string]string),
		transitionPinned:       make(map[string]map[string]struct{}),
		handshakeTimeout:       cfg.HandshakeTimeout,
		logger:                 logger,
	}
	identity, err := stream.newLocalTLSIdentity(cfg.Certificate)
	if err != nil {
		_ = listener.Close()
		return nil, fmt.Errorf("%w: %v", ErrTransportIdentity, err)
	}
	stream.local.Store(identity)
	stream.serverTLS = &tls.Config{
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			current := stream.local.Load()
			if current == nil {
				return nil, fmt.Errorf("%w: local certificate is not installed", ErrTransportIdentity)
			}
			return &current.cert, nil
		},
		ClientCAs:  cfg.RootCAs,
		ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: minimumTLSVersion,
	}
	stream.clientTLS = &tls.Config{
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			current := stream.local.Load()
			if current == nil {
				return nil, fmt.Errorf("%w: local certificate is not installed", ErrTransportIdentity)
			}
			return &current.cert, nil
		},
		RootCAs:            cfg.RootCAs,
		ServerName:         cfg.ServerName,
		MinVersion:         minimumTLSVersion,
		InsecureSkipVerify: false,
	}
	return stream, nil
}

func (s *secureStream) newLocalTLSIdentity(cert tls.Certificate) (*localTLSIdentity, error) {
	fingerprint := leafFingerprint(cert)
	if fingerprint == "" {
		return nil, ErrCertificateMaterial
	}
	hello := transportHello{
		Format:          transportHelloFormat,
		Version:         transportHelloVersion,
		ClusterID:       s.clusterID,
		GroupID:         s.groupID,
		Generation:      s.generation,
		Epoch:           s.epoch,
		Incarnation:     s.incarnation,
		NodeID:          s.localNodeID,
		CertFingerprint: fingerprint,
	}
	encoded, err := encodeTransportHello(hello)
	if err != nil {
		return nil, err
	}
	return &localTLSIdentity{cert: cert, fingerprint: fingerprint, hello: encoded}, nil
}

// installMembershipPlan atomically replaces the live peer-id/address/pin
// tables. TLS configuration itself remains immutable; every new connection is
// authenticated against the current tables in verifyPeer. Each member's pin set
// must be non-empty, the running local certificate must remain in the local
// member's set, and one fingerprint may not be shared by two members.
//
// A plan only authorizes a future configuration. Removing an old voter from the
// transport at plan-install time would reject that still-active Raft member
// before its RemoveServer can commit, including the current leader during a
// transfer. Carry only those immediate PreviousMembers that are absent from the
// successor, using their pins from the live predecessor. This transition table
// is not persisted or rebuilt at startup: a restart with the successor plan
// immediately enforces the narrower set.
func (s *secureStream) installMembershipPlan(plan MembershipPlan) error {
	if err := plan.validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrTransportIdentity, err)
	}
	members := plan.members()
	if len(members) == 0 {
		return fmt.Errorf("%w: membership plan has no members", ErrTransportIdentity)
	}
	sets := plan.effectiveCertificateSets()
	if len(sets) != len(members) {
		return fmt.Errorf("%w: membership plan pins %d certificate sets for %d members",
			ErrTransportIdentity, len(sets), len(members))
	}
	localSet, ok := sets[s.localNodeID]
	if !ok {
		return fmt.Errorf("%w: membership plan has no local certificate pin set for %q",
			ErrTransportIdentity, s.localNodeID)
	}
	current := s.local.Load()
	if current == nil || !containsFingerprint(localSet, current.fingerprint) {
		return fmt.Errorf("%w: membership plan local certificate set does not contain the running certificate",
			ErrTransportIdentity)
	}
	membersByID := make(map[string]Member, len(members))
	memberByAddr := make(map[string]string, len(members))
	pinned := make(map[string]map[string]struct{}, len(members))
	seen := make(map[string]string, len(members))
	for _, member := range members {
		set, ok := sets[member.ID]
		if !ok || len(set) == 0 {
			return fmt.Errorf("%w: member %q has no certificate pin set", ErrTransportIdentity, member.ID)
		}
		allowed := make(map[string]struct{}, len(set))
		for _, fingerprint := range set {
			if other, exists := seen[fingerprint]; exists {
				return fmt.Errorf("%w: members %q and %q pin the same certificate",
					ErrTransportIdentity, other, member.ID)
			}
			seen[fingerprint] = member.ID
			allowed[fingerprint] = struct{}{}
		}
		membersByID[member.ID] = member
		memberByAddr[member.Address] = member.ID
		pinned[member.ID] = allowed
	}
	s.membershipMu.Lock()
	transitionMembersByID := make(map[string]Member)
	transitionMemberByAddr := make(map[string]string)
	transitionPinned := make(map[string]map[string]struct{})
	fingerprintOwners := make(map[string]string, len(seen))
	for fingerprint, owner := range seen {
		fingerprintOwners[fingerprint] = owner
	}
	for _, previous := range plan.PreviousMembers {
		if _, effective := membersByID[previous.ID]; effective {
			continue
		}
		member, present := s.membersByID[previous.ID]
		if !present {
			continue
		}
		if member.Address != previous.Address {
			s.membershipMu.Unlock()
			return fmt.Errorf("%w: transition member %q address %q does not match live predecessor %q",
				ErrTransportIdentity, previous.ID, previous.Address, member.Address)
		}
		if owner, collision := memberByAddr[member.Address]; collision && owner != member.ID {
			s.membershipMu.Unlock()
			return fmt.Errorf("%w: transition member %q address %q collides with %q",
				ErrTransportIdentity, previous.ID, member.Address, owner)
		}
		previousPins := s.pinned[previous.ID]
		if len(previousPins) == 0 {
			s.membershipMu.Unlock()
			return fmt.Errorf("%w: transition member %q has no live predecessor pins",
				ErrTransportIdentity, previous.ID)
		}
		allowed := make(map[string]struct{}, len(previousPins))
		for fingerprint := range previousPins {
			if owner, collision := fingerprintOwners[fingerprint]; collision {
				s.membershipMu.Unlock()
				return fmt.Errorf("%w: transition member %q reuses certificate pin of %q",
					ErrTransportIdentity, previous.ID, owner)
			}
			fingerprintOwners[fingerprint] = previous.ID
			allowed[fingerprint] = struct{}{}
		}
		transitionMembersByID[previous.ID] = member
		transitionMemberByAddr[member.Address] = previous.ID
		transitionPinned[previous.ID] = allowed
	}
	s.membersByID = membersByID
	s.memberByAddr = memberByAddr
	s.pinned = pinned
	s.transitionMembersByID = transitionMembersByID
	s.transitionMemberByAddr = transitionMemberByAddr
	s.transitionPinned = transitionPinned
	s.membershipMu.Unlock()
	return nil
}

// installLocalCertificate validates the replacement against the already
// installed plan and atomically swaps the single snapshot used by the server
// TLS GetCertificate, client TLS GetClientCertificate and transport hello. It
// refuses unless the plan is the live v2 plan (same digest), every member has a
// non-empty set, and this node's set contains both the running and new leaf.
func (s *secureStream) installLocalCertificate(cert tls.Certificate, plan MembershipPlan) error {
	if err := validateLocalCertificate(cert); err != nil {
		return fmt.Errorf("%w: %w", ErrCertificateMaterial, err)
	}
	if err := plan.validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrCertificatePlanMismatch, err)
	}
	if plan.Version != membershipPlanVersionV2 {
		return fmt.Errorf("%w: certificate rotation requires a version 2 plan", ErrCertificatePlanMismatch)
	}
	sets := plan.effectiveCertificateSets()
	if len(sets) != len(plan.Members) {
		return fmt.Errorf("%w: plan does not pin every member", ErrCertificatePlanMismatch)
	}
	localSet := sets[s.localNodeID]
	if len(localSet) == 0 {
		return fmt.Errorf("%w: plan has no local certificate set for %q", ErrCertificatePlanMismatch, s.localNodeID)
	}
	current := s.local.Load()
	if current == nil {
		return fmt.Errorf("%w: transport has no running local certificate", ErrCertificateMaterial)
	}
	newFingerprint := leafFingerprint(cert)
	if !containsFingerprint(localSet, current.fingerprint) {
		return fmt.Errorf("%w: plan local set does not retain the running certificate %s",
			ErrCertificateNotPinned, current.fingerprint)
	}
	if !containsFingerprint(localSet, newFingerprint) {
		return fmt.Errorf("%w: new certificate %s is not in the local pin set", ErrCertificateNotPinned, newFingerprint)
	}
	if err := s.validateLocalCertificateTrust(cert); err != nil {
		return err
	}
	s.membershipMu.RLock()
	pinnedMatches := true
	for id, set := range sets {
		live, ok := s.pinned[id]
		if !ok || len(live) != len(set) {
			pinnedMatches = false
			break
		}
		for _, fingerprint := range set {
			if _, exists := live[fingerprint]; !exists {
				pinnedMatches = false
				break
			}
		}
		if !pinnedMatches {
			break
		}
	}
	s.membershipMu.RUnlock()
	if !pinnedMatches {
		return fmt.Errorf("%w: plan is not the currently installed transport pin table", ErrCertificatePlanMismatch)
	}
	identity, err := s.newLocalTLSIdentity(cert)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCertificateMaterial, err)
	}
	if current.fingerprint == newFingerprint {
		return nil
	}
	s.local.Store(identity)
	return nil
}

// validateLocalCertificateTrust rejects a replacement leaf that is pinned by
// the plan but does not chain to the same root store used for peer TLS. A pin
// alone is an operator assertion; the chain check prevents installing a leaf
// that would make every subsequent handshake fail.
func (s *secureStream) validateLocalCertificateTrust(cert tls.Certificate) error {
	if len(cert.Certificate) == 0 {
		return fmt.Errorf("%w: missing local certificate", ErrCertificateMaterial)
	}
	roots := s.serverTLS.ClientCAs
	if roots == nil {
		return fmt.Errorf("%w: transport has no root CAs", ErrCertificateMaterial)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return fmt.Errorf("%w: parse replacement leaf: %v", ErrCertificateMaterial, err)
	}
	intermediates := x509.NewCertPool()
	for index, der := range cert.Certificate[1:] {
		intermediate, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("%w: parse replacement intermediate %d: %v", ErrCertificateMaterial, index, err)
		}
		intermediates.AddCert(intermediate)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots: roots, Intermediates: intermediates,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
	}); err != nil {
		return fmt.Errorf("%w: replacement certificate is not trusted by the cluster CA: %v", ErrCertificateMaterial, err)
	}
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
	identity := s.local.Load()
	if identity == nil {
		return nil, fmt.Errorf("%w: local certificate is not installed", ErrTransportIdentity)
	}
	serverConfig := s.serverTLS.Clone()
	serverConfig.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		return &identity.cert, nil
	}
	conn := tls.Server(raw, serverConfig)
	deadline := time.Now().Add(s.handshakeTimeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if err := conn.Handshake(); err != nil {
		return nil, fmt.Errorf("%w: TLS handshake: %v", ErrTransportIdentity, err)
	}
	hello, err := exchangeTransportHello(conn, identity.hello, s.handshakeTimeout)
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
	if !ok {
		wantNodeID, ok = s.transitionMemberByAddr[string(address)]
	}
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
	identity := s.local.Load()
	if identity == nil {
		_ = raw.Close()
		return nil, fmt.Errorf("%w: local certificate is not installed", ErrTransportIdentity)
	}
	clientConfig := s.clientTLS.Clone()
	clientConfig.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return &identity.cert, nil
	}
	conn := tls.Client(raw, clientConfig)
	if err := conn.SetDeadline(deadline); err != nil {
		_ = raw.Close()
		return nil, err
	}
	if err := conn.Handshake(); err != nil {
		_ = raw.Close()
		return nil, fmt.Errorf("%w: TLS handshake with %q: %v", ErrTransportIdentity, address, err)
	}
	hello, err := exchangeTransportHello(conn, identity.hello, s.handshakeTimeout)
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
	if !memberOK {
		_, memberOK = s.transitionMembersByID[hello.NodeID]
		pinned, pinOK = s.transitionPinned[hello.NodeID]
	}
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
	if !pinOK {
		return fmt.Errorf("%w: certificate for %q has no pinned certificate set", ErrTransportIdentity, hello.NodeID)
	}
	if _, allowed := pinned[fingerprint]; !allowed {
		return fmt.Errorf("%w: certificate for %q is not in the pinned member certificate set", ErrTransportIdentity, hello.NodeID)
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
		applyMembershipPlanPins(&secure, *opts.Membership)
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
