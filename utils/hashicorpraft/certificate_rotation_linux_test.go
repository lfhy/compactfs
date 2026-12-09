//go:build linux

package hashicorpraft

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

const (
	certRotationCluster     = "cert-rotation-test-cluster"
	certRotationGroup       = "cert-rotation-test-group"
	certRotationPeerNode    = "raft:cert-rotation"
	certRotationIncarnation = "cert-rotation-incarnation"
	certRotationEpoch       = uint64(42)
	certRotationGeneration  = uint64(2)
)

func certRotationMemberList(ids, addrs []string) []Member {
	members := make([]Member, len(ids))
	for i := range ids {
		members[i] = Member{ID: ids[i], Address: addrs[i]}
	}
	return members
}

func certRotationMembershipMembers(members []Member) []MembershipMember {
	planned := make([]MembershipMember, len(members))
	for i, member := range members {
		planned[i] = MembershipMember{ID: member.ID, Address: member.Address}
	}
	return planned
}

func openCertificateRotationNode(t *testing.T, dir, id, addr string, members []Member, plan MembershipPlan,
	cert tls.Certificate, pins map[string]string, roots *x509.CertPool) (*Node, *membershipTestFSM) {
	t.Helper()
	fsm := &membershipTestFSM{state: make(map[string]string)}
	peerPins := make(map[string]string, len(pins))
	for memberID, fingerprint := range pins {
		peerPins[memberID] = fingerprint
	}
	node, err := Open(Options{
		Dir: dir, ClusterID: certRotationCluster, NodeID: id,
		PeerNodeID: certRotationPeerNode, Incarnation: certRotationIncarnation, Epoch: certRotationEpoch,
		GroupID: certRotationGroup, Generation: certRotationGeneration, Bind: addr, Advertise: addr,
		Members: members, Membership: &plan,
		HeartbeatTimeout: 120 * time.Millisecond,
		ElectionTimeout:  120 * time.Millisecond,
		LeaderLease:      60 * time.Millisecond,
		CommitTimeout:    10 * time.Millisecond,
		SecureTransport: &SecureTransport{
			Certificate:      cert,
			RootCAs:          roots,
			ServerName:       "127.0.0.1",
			PeerCertificates: peerPins,
			HandshakeTimeout: 3 * time.Second,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(t.Context(), fsm.hooks()); err != nil {
		_ = node.Close()
		t.Fatalf("start %s: %v", id, err)
	}
	return node, fsm
}

// certRotationHello builds the static transport identity used by raw TLS
// probes. It deliberately allows an old fingerprint to be supplied.
func certRotationHello(nodeID, fingerprint string) transportHello {
	return transportHello{
		Format: transportHelloFormat, Version: transportHelloVersion,
		ClusterID: certRotationCluster, GroupID: certRotationGroup,
		Generation: certRotationGeneration, Epoch: certRotationEpoch,
		Incarnation: certRotationIncarnation, NodeID: nodeID,
		CertFingerprint: fingerprint,
	}
}

func certRotationClientTLS(cert tls.Certificate, roots *x509.CertPool) *tls.Config {
	return &tls.Config{
		Certificates:       []tls.Certificate{cert},
		RootCAs:            roots,
		ServerName:         "127.0.0.1",
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: false,
	}
}

// probeCertificateHello returns nil when the server completed the transport
// hello and accepted the connection, ErrTransportIdentity when it closed after
// the hello, and another error when the outcome is ambiguous.
func probeCertificateHello(t *testing.T, addr string, clientTLS *tls.Config, hello transportHello) error {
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
		return fmt.Errorf("TLS handshake: %w", err)
	}
	frame, err := encodeTransportHello(hello)
	if err != nil {
		return err
	}
	if _, err := conn.Write(frame); err != nil {
		return fmt.Errorf("write hello: %w", err)
	}
	if _, err := readTransportHelloFrame(conn); err != nil {
		return fmt.Errorf("read server hello: %w", err)
	}
	// A rejection closes the raw connection immediately after the server hello.
	// An acceptance hands the connection to Raft, which stays silent until the
	// first frame; a short read timeout is therefore the positive sentinel.
	_ = conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	var one [1]byte
	n, err := conn.Read(one[:])
	if n > 0 || err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
		return ErrTransportIdentity
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return nil
	}
	return fmt.Errorf("wait for identity decision: %w", err)
}

// TestHashicorpRaftCertificateRotationInProcess is the real in-process mTLS
// cluster gate: three Nodes exchange Raft traffic over loopback TLS, install a
// dual-pin v2 plan, rotate all three leaves while proposals continue, force a
// leader hard-stop, and finally remove the old pins and prove an old client
// certificate is rejected.
func TestHashicorpRaftCertificateRotationInProcess(t *testing.T) {
	root := t.TempDir()
	ca := newTestAuthority(t)
	ids := []string{"cert-1", "cert-2", "cert-3"}
	oldCerts := make(map[string]tls.Certificate, len(ids))
	newCerts := make(map[string]tls.Certificate, len(ids))
	oldPins := make(map[string]string, len(ids))
	newPins := make(map[string]string, len(ids))
	for _, id := range ids {
		cert, fingerprint := ca.issue(t, id+"-old")
		oldCerts[id], oldPins[id] = cert, fingerprint
		cert, fingerprint = ca.issue(t, id+"-new")
		newCerts[id], newPins[id] = cert, fingerprint
	}
	addrs := []string{testTCPAddr(t), testTCPAddr(t), testTCPAddr(t)}
	members := certRotationMemberList(ids, addrs)
	plan1, err := BuildMembershipPlan(certRotationCluster, certRotationGroup, 1, nil, members, members, oldPins)
	if err != nil {
		t.Fatal(err)
	}
	nodes := make([]*Node, len(ids))
	fsms := make([]*membershipTestFSM, len(ids))
	for i, id := range ids {
		dir := filepath.Join(root, id)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := PublishMembershipPlan(dir, plan1); err != nil {
			t.Fatal(err)
		}
		nodes[i], fsms[i] = openCertificateRotationNode(t, dir, id, addrs[i], members, plan1, oldCerts[id], oldPins, ca.pool)
	}
	defer func() {
		for _, node := range nodes {
			if node != nil {
				_ = node.Close()
			}
		}
	}()
	leader := waitMembershipLeader(t, nodes)
	if _, err := leader.Propose(t.Context(), []byte("before-rotation")); err != nil {
		t.Fatal(err)
	}
	for _, fsm := range fsms {
		waitMembershipState(t, fsm, "before-rotation")
	}

	sets := make(map[string][]string, len(ids))
	for _, id := range ids {
		sets[id] = []string{oldPins[id], newPins[id]}
	}
	planned := certRotationMembershipMembers(members)
	plan2, err := BuildMembershipPlanWithCertificateSets(certRotationCluster, certRotationGroup, 2, &plan1, members, planned, sets)
	if err != nil {
		t.Fatalf("build dual-pin plan: %v", err)
	}
	for i, node := range nodes {
		if err := node.InstallMembershipPlan(t.Context(), plan2); err != nil {
			t.Fatalf("install dual-pin plan on %s: %v", ids[i], err)
		}
		if got := node.MembershipPlan(); got == nil || got.Digest != plan2.Digest || got.Version != membershipPlanVersionV2 {
			t.Fatalf("live plan on %s = %+v", ids[i], got)
		}
		if set := node.MembershipPlan().PeerCertificateSet(ids[i]); len(set) != 2 {
			t.Fatalf("local pin set on %s = %v", ids[i], set)
		}
	}

	// Rotate all three leaves concurrently while the leader accepts proposals.
	var rotateWG sync.WaitGroup
	rotateErr := make(chan error, len(ids))
	for i, id := range ids {
		rotateWG.Add(1)
		go func(i int, id string) {
			defer rotateWG.Done()
			if err := nodes[i].InstallLocalCertificate(t.Context(), newCerts[id], plan2); err != nil {
				rotateErr <- fmt.Errorf("rotate %s: %w", id, err)
			}
		}(i, id)
	}
	duringErr := make(chan error, 1)
	go func() {
		for i := 0; i < 20; i++ {
			if _, err := leader.Propose(t.Context(), []byte(fmt.Sprintf("during-%02d", i))); err != nil {
				duringErr <- fmt.Errorf("proposal during rotation: %w", err)
				return
			}
		}
		duringErr <- nil
	}()
	rotateWG.Wait()
	close(rotateErr)
	for err := range rotateErr {
		t.Fatal(err)
	}
	if err := <-duringErr; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		for _, fsm := range fsms {
			waitMembershipState(t, fsm, fmt.Sprintf("during-%02d", i))
		}
	}
	for i, node := range nodes {
		if got := node.secure.local.Load(); got == nil || got.fingerprint != newPins[ids[i]] {
			t.Fatalf("local active fingerprint on %s = %+v", ids[i], got)
		}
	}
	// The server-side GetCertificate path must present the same new leaf. Inspect
	// the verified peer chain from a fresh TLS connection to node-3.
	serverTLSConn, err := tls.Dial("tcp", addrs[2], &tls.Config{
		RootCAs: ca.pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("inspect rotated server certificate: %v", err)
	}
	state := serverTLSConn.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		_ = serverTLSConn.Close()
		t.Fatal("rotated server presented no certificate")
	}
	sum := sha256.Sum256(state.PeerCertificates[0].Raw)
	observed := hex.EncodeToString(sum[:])
	_ = serverTLSConn.Close()
	if observed != newPins[ids[2]] {
		t.Fatalf("server certificate fingerprint=%s, want %s", observed, newPins[ids[2]])
	}

	// The old certificate is still accepted by a peer because plan2 retains
	// both fingerprints. This is the explicit rollback/overlap window.
	if err := probeCertificateHello(t, addrs[1], certRotationClientTLS(oldCerts[ids[0]], ca.pool), certRotationHello(ids[0], oldPins[ids[0]])); err != nil {
		t.Fatalf("old certificate probe during dual-pin window: %v", err)
	}

	leader = waitMembershipLeader(t, nodes)
	if _, err := leader.Propose(t.Context(), []byte("after-rotation")); err != nil {
		t.Fatal(err)
	}
	for _, fsm := range fsms {
		waitMembershipState(t, fsm, "after-rotation")
	}

	// In-process leader hard-stop: close both listener/transport and stop Raft
	// without transferring leadership. This is the closest in-process analogue
	// of a process kill; it is not an OS SIGKILL and the report says so.
	hardStopLeader := func(node *Node) {
		if node.secure != nil {
			_ = node.secure.Close()
		}
		if node.trans != nil {
			_ = node.trans.Close()
		}
		if node.engine != nil {
			_ = node.engine.Shutdown()
		}
	}
	hardStopLeader(leader)
	survivors := make([]*Node, 0, len(nodes)-1)
	survivorFSMs := make([]*membershipTestFSM, 0, len(fsms)-1)
	for i, node := range nodes {
		if node != leader {
			survivors = append(survivors, node)
			survivorFSMs = append(survivorFSMs, fsms[i])
		}
	}
	newLeader := waitMembershipLeader(t, survivors)
	if newLeader == leader {
		t.Fatal("hard-stopped leader was still elected")
	}
	if _, err := newLeader.Propose(t.Context(), []byte("after-leader-stop")); err != nil {
		t.Fatalf("proposal after leader hard-stop: %v", err)
	}
	for _, fsm := range survivorFSMs {
		waitMembershipState(t, fsm, "after-leader-stop")
	}

	// Publish the final plan with only the new fingerprint, then prove the old
	// client certificate is rejected by a real TLS dial while the new one is
	// still accepted and can commit.
	finalSets := make(map[string][]string, len(ids))
	for _, id := range ids {
		finalSets[id] = []string{newPins[id]}
	}
	plan3, err := BuildMembershipPlanWithCertificateSets(certRotationCluster, certRotationGroup, 3, &plan2, members, planned, finalSets)
	if err != nil {
		t.Fatalf("build final plan: %v", err)
	}
	for i, node := range survivors {
		if err := node.InstallMembershipPlan(t.Context(), plan3); err != nil {
			t.Fatalf("install final plan on survivor %d: %v", i, err)
		}
	}
	oldNodeID := survivors[0].opts.NodeID
	probeTarget := survivors[1].opts.Advertise
	if err := probeCertificateHello(t, probeTarget, certRotationClientTLS(oldCerts[oldNodeID], ca.pool), certRotationHello(oldNodeID, oldPins[oldNodeID])); !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("old certificate after final plan err=%v, want %v", err, ErrTransportIdentity)
	}
	conn, err := survivors[0].secure.Dial(raft.ServerAddress(probeTarget), 2*time.Second)
	if err != nil {
		t.Fatalf("new certificate dial after final plan: %v", err)
	}
	_ = conn.Close()
	if _, err := newLeader.Propose(t.Context(), []byte("after-old-pin-removal")); err != nil {
		t.Fatal(err)
	}
	for _, fsm := range survivorFSMs {
		waitMembershipState(t, fsm, "after-old-pin-removal")
	}
}

// TestNodeInstallLocalCertificateErrorClassification exercises the explicit
// sequence guard and refusal classes on a real one-node mutual-TLS engine.
func TestNodeInstallLocalCertificateErrorClassification(t *testing.T) {
	root := t.TempDir()
	ca := newTestAuthority(t)
	otherCA := newTestAuthority(t)
	id := "cert-single"
	addr := testTCPAddr(t)
	members := []Member{{ID: id, Address: addr}}
	oldCert, oldPin := ca.issue(t, id+"-old")
	newCert, newPin := ca.issue(t, id+"-new")
	plan1, err := BuildMembershipPlan(certRotationCluster, certRotationGroup, 1, nil, members, members,
		map[string]string{id: oldPin})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := PublishMembershipPlan(dir, plan1); err != nil {
		t.Fatal(err)
	}
	node, _ := openCertificateRotationNode(t, dir, id, addr, members, plan1, oldCert, map[string]string{id: oldPin}, ca.pool)
	defer func() { _ = node.Close() }()
	plan2, err := BuildMembershipPlanWithCertificateSets(certRotationCluster, certRotationGroup, 2, &plan1,
		members, certRotationMembershipMembers(members), map[string][]string{id: {oldPin, newPin}})
	if err != nil {
		t.Fatal(err)
	}

	if err := node.InstallLocalCertificate(t.Context(), newCert, plan2); !errors.Is(err, ErrCertificateRotation) || !errors.Is(err, ErrCertificatePlanMismatch) {
		t.Fatalf("rotation before plan install err=%v", err)
	}
	if err := node.InstallMembershipPlan(t.Context(), plan2); err != nil {
		t.Fatal(err)
	}
	if err := node.InstallLocalCertificate(t.Context(), tls.Certificate{}, plan2); !errors.Is(err, ErrCertificateRotation) || !errors.Is(err, ErrCertificateMaterial) {
		t.Fatalf("empty certificate err=%v", err)
	}
	wrongCert, _ := otherCA.issue(t, id+"-wrong")
	if err := node.InstallLocalCertificate(t.Context(), wrongCert, plan2); !errors.Is(err, ErrCertificateRotation) || !errors.Is(err, ErrCertificateNotPinned) {
		t.Fatalf("unpinned certificate err=%v", err)
	}
	mismatched := tls.Certificate{Certificate: newCert.Certificate, PrivateKey: wrongCert.PrivateKey}
	if err := node.InstallLocalCertificate(t.Context(), mismatched, plan2); !errors.Is(err, ErrCertificateRotation) || !errors.Is(err, ErrCertificateMaterial) {
		t.Fatalf("mismatched key err=%v", err)
	}
	if err := node.InstallLocalCertificate(t.Context(), newCert, plan2); err != nil {
		t.Fatalf("valid rotation: %v", err)
	}
	if got := node.secure.local.Load(); got == nil || got.fingerprint != newPin {
		t.Fatalf("active fingerprint after rotation = %+v", got)
	}
}

// TestNodeInstallLocalCertificateRejectsUntrustedPinnedLeaf separates the plan
// pin assertion from PKI trust: a certificate signed by another CA must not be
// installed even when an explicitly built overlap plan pins its fingerprint.
func TestNodeInstallLocalCertificateRejectsUntrustedPinnedLeaf(t *testing.T) {
	root := t.TempDir()
	ca := newTestAuthority(t)
	otherCA := newTestAuthority(t)
	id := "cert-untrusted"
	addr := testTCPAddr(t)
	members := []Member{{ID: id, Address: addr}}
	oldCert, oldPin := ca.issue(t, id+"-old")
	untrustedCert, untrustedPin := otherCA.issue(t, id+"-untrusted")
	plan1, err := BuildMembershipPlan(certRotationCluster, certRotationGroup, 1, nil, members, members,
		map[string]string{id: oldPin})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := PublishMembershipPlan(dir, plan1); err != nil {
		t.Fatal(err)
	}
	node, _ := openCertificateRotationNode(t, dir, id, addr, members, plan1, oldCert, map[string]string{id: oldPin}, ca.pool)
	defer func() { _ = node.Close() }()
	plan2, err := BuildMembershipPlanWithCertificateSets(certRotationCluster, certRotationGroup, 2, &plan1,
		members, certRotationMembershipMembers(members), map[string][]string{id: {oldPin, untrustedPin}})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.InstallMembershipPlan(t.Context(), plan2); err != nil {
		t.Fatal(err)
	}
	if err := node.InstallLocalCertificate(t.Context(), untrustedCert, plan2); !errors.Is(err, ErrCertificateRotation) || !errors.Is(err, ErrCertificateMaterial) || !strings.Contains(err.Error(), "not trusted") {
		t.Fatalf("untrusted pinned certificate err=%v, want material/chain refusal", err)
	}
	if got := node.LocalCertificateFingerprint(); got != oldPin {
		t.Fatalf("failed trust check changed active fingerprint to %q, want %q", got, oldPin)
	}
}
