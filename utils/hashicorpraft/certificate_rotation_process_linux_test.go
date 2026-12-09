//go:build linux

package hashicorpraft_test

import (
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
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	hashicorpraft "github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	processRotationCluster     = "cert-rotation-process-cluster"
	processRotationGroup       = "cert-rotation-process-group"
	processRotationIncarnation = "cert-rotation-process-incarnation"
	processRotationGeneration  = uint64(3)
	processRotationEpoch       = uint64(17)
)

func processRotationMembers(members []hashicorpraft.Member) []hashicorpraft.MembershipMember {
	planned := make([]hashicorpraft.MembershipMember, len(members))
	for i, member := range members {
		planned[i] = hashicorpraft.MembershipMember{ID: member.ID, Address: member.Address}
	}
	return planned
}

// probeProcessCertificateHello opens a real TCP+TLS connection with the given
// client leaf and transport identity. It returns nil when the server accepted
// the hello (the connection stays open for Raft), ErrTransportIdentity when the
// server closed it after its own hello, and any other error otherwise.
func probeProcessCertificateHello(t *testing.T, target string, clientCert tls.Certificate, caFile, expectedServerPin,
	nodeID, fingerprint string) error {
	t.Helper()
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return errors.New("CA file has no certificates")
	}
	raw, err := net.DialTimeout("tcp", target, 2*time.Second)
	if err != nil {
		return err
	}
	defer raw.Close()
	conn := tls.Client(raw, &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      pool,
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return err
	}
	if err := conn.Handshake(); err != nil {
		return fmt.Errorf("TLS handshake: %w", err)
	}
	state := conn.ConnectionState()
	if len(state.PeerCertificates) == 0 {
		return errors.New("server presented no certificate")
	}
	sum := sha256.Sum256(state.PeerCertificates[0].Raw)
	if got := hex.EncodeToString(sum[:]); got != expectedServerPin {
		return fmt.Errorf("server certificate fingerprint=%s, want %s", got, expectedServerPin)
	}

	hello := map[string]any{
		"format": "compactfs-hashicorp-raft-transport", "version": 1,
		"cluster_id": processRotationCluster, "group_id": processRotationGroup,
		"generation": processRotationGeneration, "epoch": processRotationEpoch,
		"incarnation": processRotationIncarnation, "node_id": nodeID,
		"cert_fingerprint": fingerprint,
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
	if _, err := conn.Write(frame); err != nil {
		return fmt.Errorf("write hello: %w", err)
	}

	header := make([]byte, len("CPFS-RFT1")+4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return fmt.Errorf("read server hello: %w", err)
	}
	if string(header[:len("CPFS-RFT1")]) != "CPFS-RFT1" {
		return errors.New("bad server hello magic")
	}
	size := int(binary.BigEndian.Uint32(header[len("CPFS-RFT1"):]))
	if size <= 0 || size > 4096 {
		return fmt.Errorf("invalid server hello size %d", size)
	}
	body := make([]byte, size)
	if _, err := io.ReadFull(conn, body); err != nil {
		return fmt.Errorf("read server hello body: %w", err)
	}
	var remote struct {
		Format          string `json:"format"`
		Version         int    `json:"version"`
		NodeID          string `json:"node_id"`
		CertFingerprint string `json:"cert_fingerprint"`
	}
	if err := json.Unmarshal(body, &remote); err != nil {
		return fmt.Errorf("decode server hello: %w", err)
	}
	if remote.Format != "compactfs-hashicorp-raft-transport" || remote.Version != 1 ||
		remote.CertFingerprint != expectedServerPin {
		return fmt.Errorf("unexpected server hello %+v", remote)
	}

	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	one := make([]byte, 1)
	n, err := conn.Read(one)
	if n > 0 {
		return nil
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) {
		return hashicorpraft.ErrTransportIdentity
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return nil
	}
	return fmt.Errorf("wait for identity decision: %w", err)
}

// TestHashicorpRaftCertificateRotationProcessSIGKILL is the multi-process
// loopback extension of the in-process rotation gate. Three real child
// processes run mutual-TLS Raft; all three rotate their leaves, then the
// current leader is killed with SIGKILL and a survivor must commit before the
// final new-only plan rejects a real old-certificate dial.
func TestHashicorpRaftCertificateRotationProcessSIGKILL(t *testing.T) {
	if os.Getenv(helperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	ids := []string{"rot-1", "rot-2", "rot-3"}
	fixture := buildTLSFixture(t, root, ids)
	newCerts := make(map[string]tls.Certificate, len(ids))
	newPins := make(map[string]string, len(ids))
	for _, id := range ids {
		cert, fingerprint := issueLeaf(t, fixture.caCert, fixture.caKey, id+"-new")
		newCerts[id], newPins[id] = cert, fingerprint
		writeLeafFiles(t, root, id+"-new", cert)
	}
	addrs := []string{reserveTCPAddr(t), reserveTCPAddr(t), reserveTCPAddr(t)}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addrs[i]}
	}
	plan1, err := hashicorpraft.BuildMembershipPlan(
		processRotationCluster, processRotationGroup, 1, nil, members, members, fixture.pins)
	if err != nil {
		t.Fatal(err)
	}
	plan1Path := filepath.Join(root, "plan-v1.json")
	if err := hashicorpraft.PublishMembershipPlanFile(plan1Path, plan1); err != nil {
		t.Fatal(err)
	}

	children := make([]*processNode, 0, len(ids))
	for i, id := range ids {
		spec := nodeSpec{
			Dir:         filepath.Join(root, id),
			Cluster:     processRotationCluster,
			ID:          id,
			Bind:        addrs[i],
			Incarnation: processRotationIncarnation,
			Members:     members,
			Membership:  plan1Path,
			TLS: &tlsProcessSpec{
				CertFile:   filepath.Join(root, id+".crt"),
				KeyFile:    filepath.Join(root, id+".key"),
				CAFile:     fixture.caFile,
				Peers:      fixture.pins,
				ServerName: "127.0.0.1",
				GroupID:    processRotationGroup,
				Generation: processRotationGeneration,
				Epoch:      processRotationEpoch,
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
	leader.propose(t, "process-before", "v1")
	want := map[string]string{"process-before": "v1"}
	waitForStateKeys(t, children, want, 20*time.Second)

	sets := make(map[string][]string, len(ids))
	for _, id := range ids {
		sets[id] = []string{fixture.pins[id], newPins[id]}
	}
	plan2, err := hashicorpraft.BuildMembershipPlanWithCertificateSets(
		processRotationCluster, processRotationGroup, 2, &plan1, members, processRotationMembers(members), sets)
	if err != nil {
		t.Fatal(err)
	}
	plan2Path := filepath.Join(root, "plan-v2.json")
	if err := hashicorpraft.PublishMembershipPlanFile(plan2Path, plan2); err != nil {
		t.Fatal(err)
	}
	for _, child := range children {
		reply := child.request(t, "install-plan "+plan2Path)
		if !reply.OK {
			t.Fatalf("install dual-pin plan on %s: %s\n%s", child.spec.ID, reply.Error, child.output())
		}
	}

	// Rotate every child, including the leader, while commits continue.
	for i, child := range children {
		reply := child.request(t, fmt.Sprintf("install-cert %s %s %s",
			filepath.Join(root, child.spec.ID+"-new.crt"),
			filepath.Join(root, child.spec.ID+"-new.key"), plan2Path))
		if !reply.OK {
			t.Fatalf("rotate %s: %s\n%s", child.spec.ID, reply.Error, child.output())
		}
		key := fmt.Sprintf("process-during-%d", i)
		leader.propose(t, key, "rotated")
		want[key] = "rotated"
	}
	waitForStateKeys(t, children, want, 20*time.Second)

	// The server TLS callback in a real child must present the new leaf.
	serverConn, err := tls.Dial("tcp", leader.spec.Bind, &tls.Config{
		Certificates: []tls.Certificate{newCerts[leader.spec.ID]},
		RootCAs:      mustCertPool(t, fixture.caFile),
		ServerName:   "127.0.0.1",
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("inspect rotated child server certificate: %v", err)
	}
	peerCerts := serverConn.ConnectionState().PeerCertificates
	_ = serverConn.Close()
	if len(peerCerts) == 0 {
		t.Fatal("rotated child presented no certificate")
	}
	sum := sha256.Sum256(peerCerts[0].Raw)
	if got := hex.EncodeToString(sum[:]); got != newPins[leader.spec.ID] {
		t.Fatalf("child server certificate fingerprint=%s, want %s", got, newPins[leader.spec.ID])
	}

	leader.kill(t)
	survivors := make([]*processNode, 0, len(children)-1)
	for _, child := range children {
		if child != leader {
			survivors = append(survivors, child)
		}
	}
	newLeader := waitForLeader(t, survivors, 40*time.Second)
	if newLeader.spec.ID == leader.spec.ID {
		t.Fatal("SIGKILLed leader still reported as leader")
	}
	newLeader.barrier(t)
	newLeader.propose(t, "process-after-sigkill", "committed")
	want["process-after-sigkill"] = "committed"
	waitForStateKeys(t, survivors, want, 20*time.Second)

	finalSets := make(map[string][]string, len(ids))
	for _, id := range ids {
		finalSets[id] = []string{newPins[id]}
	}
	plan3, err := hashicorpraft.BuildMembershipPlanWithCertificateSets(
		processRotationCluster, processRotationGroup, 3, &plan2, members, processRotationMembers(members), finalSets)
	if err != nil {
		t.Fatal(err)
	}
	plan3Path := filepath.Join(root, "plan-v3.json")
	if err := hashicorpraft.PublishMembershipPlanFile(plan3Path, plan3); err != nil {
		t.Fatal(err)
	}
	for _, child := range survivors {
		reply := child.request(t, "install-plan "+plan3Path)
		if !reply.OK {
			t.Fatalf("install new-only plan on %s: %s\n%s", child.spec.ID, reply.Error, child.output())
		}
	}

	target := survivors[0]
	oldOwner := survivors[1].spec.ID
	if oldOwner == target.spec.ID {
		oldOwner = survivors[0].spec.ID
	}
	err = probeProcessCertificateHello(t, target.spec.Bind, fixture.certs[oldOwner], fixture.caFile,
		newPins[target.spec.ID], oldOwner, fixture.pins[oldOwner])
	if !errors.Is(err, hashicorpraft.ErrTransportIdentity) {
		t.Fatalf("old certificate after new-only plan err=%v, want %v\n%s", err, hashicorpraft.ErrTransportIdentity, target.output())
	}
	if err := probeProcessCertificateHello(t, target.spec.Bind, newCerts[oldOwner], fixture.caFile,
		newPins[target.spec.ID], oldOwner, newPins[oldOwner]); err != nil {
		t.Fatalf("new certificate after new-only plan: %v\n%s", err, target.output())
	}
	newLeader.propose(t, "process-final", "new-only")
	want["process-final"] = "new-only"
	waitForStateKeys(t, survivors, want, 20*time.Second)
}

func mustCertPool(t *testing.T, path string) *x509.CertPool {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		t.Fatal("CA file has no certificates")
	}
	return pool
}
