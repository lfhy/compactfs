//go:build linux

package authority

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// The held listener lets Node.Start return while the test-owned transport has
// not accepted an inbound RPC. Close always unblocks Accept, including failure.
type authorityHCHeldListener struct {
	net.Listener
	resume, closed        chan struct{}
	resumeOnce, closeOnce sync.Once
}

func (l *authorityHCHeldListener) Accept() (net.Conn, error) {
	select {
	case <-l.resume:
		return l.Listener.Accept()
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *authorityHCHeldListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// This is a real cross-member runtime InstallSnapshot regression. The fresh
// seed uses each manifest member's distinct PeerNodeID; a lagging follower must
// install a later snapshot produced by another member after Start has returned.
// The domains are deterministic test stores, not product Auth or Meta stores.
func TestHashiCorpManifestPeerRuntimeSnapshot(t *testing.T) {
	root, err := os.MkdirTemp("", "snapshot-peer-runtime-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if t.Failed() || os.Getenv("CPFS_SNAPSHOT_PEER_KEEP") == "1" {
			t.Logf("retained owned runtime snapshot evidence: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Error(err)
		}
	})
	manifest, image := seedProcessMigrationImage(t)
	imageDir := filepath.Join(root, "image")
	if err := os.Mkdir(imageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := PublishAuthoritySnapshotImageArtifact(imageDir, manifest, image, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "source")
	fenceID := seedDurableMigrationFence(t, source, manifest)
	membershipPath := seedWeightedSourceMembershipEvidence(t, source, manifest, fenceID)
	ids := []string{"snapshot-1", "snapshot-2", "snapshot-3"}
	fixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := make([]*net.TCPListener, len(ids))
	members := make([]hashicorpraft.Member, len(ids))
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	destinations := make(map[string]string, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		listeners[i] = reserveAuthorityHCListener(t)
		address := listeners[i].Addr().String()
		members[i] = hashicorpraft.Member{ID: id, Address: address}
		targetMembers[i] = HashiCorpTargetMember{NodeID: id, Address: address, PeerNodeID: "raft:" + id,
			Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch, CertificateFingerprint: fixture.pins[id]}
		directory := filepath.Join(root, id)
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		destinations[id] = filepath.Join(directory, hashicorpStateDirName)
		specs[i] = authorityHCProcessSpec{Directory: directory, ClusterID: manifest.Source.ClusterID, NodeID: id,
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			GroupID: "manifest-runtime-snapshot", Generation: 4, Bind: address, Advertise: address, Members: members,
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"), CAFile: fixture.caFile,
			Peers: fixture.pins, listener: listeners[i], TrailingLogs: 1}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, specs[0].GroupID, 4, manifest.Source.Epoch, targetMembers, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{Authority: manifest, Target: target,
		SourceDirectory: source, SourceFenceID: fenceID, SourceMembershipPath: membershipPath, ImageDir: imageDir,
		Destinations: destinations, Quarantine: filepath.Join(root, "quarantine")}); err != nil {
		t.Fatal(err)
	}
	processes := make(map[string]*authorityHCProcess, len(ids))
	for _, spec := range specs {
		if err := publishAuthorityMigration(spec.Directory, manifest, nil); err != nil {
			t.Fatal(err)
		}
		if err := PublishHashiCorpTargetManifest(HashiCorpTargetManifestPath(spec.Directory), target); err != nil {
			t.Fatal(err)
		}
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader := waitAuthorityHCLeader(t, processes, 20*time.Second)
	waitAuthorityHCConverged(t, processes, 3, 20*time.Second)
	var lagging *authorityHCProcess
	for _, process := range processes {
		if process != leader {
			lagging = process
			break
		}
	}
	lagging.kill()
	delete(processes, lagging.spec.NodeID)
	localMarkers := map[string][]byte{}
	for _, name := range []string{"engine-identity.json", "bootstrap-state.json"} {
		raw, err := os.ReadFile(filepath.Join(lagging.spec.Directory, hashicorpStateDirName, name))
		if err != nil {
			t.Fatal(err)
		}
		localMarkers[name] = raw
	}
	for _, request := range []authorityHCRequest{
		{Op: "transact", Domain: "namespace", Payload: `{"key":"snapshot-four","value":"four"}`},
		{Op: "transact", Domain: "writer-lease", Payload: `{"key":"snapshot-five","value":"five"}`},
	} {
		if result := mustAuthorityHCCall(t, leader, request); result.Error != "" {
			t.Fatalf("append before snapshot: %+v", result)
		}
	}
	waitAuthorityHCConverged(t, processes, 5, 20*time.Second)
	if result := mustAuthorityHCCall(t, leader, authorityHCRequest{Op: "snapshot"}); result.Error != "" {
		t.Fatalf("snapshot: %+v", result)
	}
	// Retire parent-owned sockets queued while the child was stopped. The
	// retained listener keeps its port owned but never sends Raft responses.
	if err := lagging.spec.listener.SetDeadline(time.Now().Add(10 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	for {
		conn, err := lagging.spec.listener.Accept()
		if err != nil {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				break
			}
			t.Fatal(err)
		}
		_ = conn.Close()
	}
	if err := lagging.spec.listener.SetDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	restartSpec := lagging.spec
	restartSpec.HoldInbound = true
	restarted := startAuthorityHCProcess(t, restartSpec)
	processes[lagging.spec.NodeID] = restarted
	baseline := mustAuthorityHCStatus(t, restarted)
	if baseline.Status.Applied != 3 {
		t.Fatalf("held follower changed its original cut: %+v", baseline)
	}
	if response := mustAuthorityHCCall(t, restarted, authorityHCRequest{Op: "resume-inbound"}); response.Error != "" {
		t.Fatalf("resume inbound: %+v", response)
	}
	if result := mustAuthorityHCCall(t, leader, authorityHCRequest{Op: "transact", Domain: "namespace", Payload: `{"key":"snapshot-six","value":"six"}`}); result.Error != "" {
		t.Fatalf("snapshot tail: %+v", result)
	}
	deadline := time.Now().Add(10 * time.Second)
	var observed authorityHCResponse
	for time.Now().Before(deadline) {
		observed = mustAuthorityHCStatus(t, restarted)
		if observed.Status.Applied == 6 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if observed.Status.Applied != 6 {
		t.Fatalf("cross-member runtime snapshot did not catch up: %+v\nreceiver stderr:\n%s\nleader stderr:\n%s", observed, restarted.stderr.String(), leader.stderr.String())
	}
	for _, domain := range []string{"namespace", "inode-attributes", "writer-lease"} {
		if observed.Restores[domain] <= baseline.Restores[domain] {
			t.Fatalf("no runtime restore after Start returned: baseline=%+v observed=%+v", baseline.Restores, observed)
		}
	}
	if observed.Values["namespace/snapshot-four"] != "four" || observed.Values["writer-lease/snapshot-five"] != "five" || observed.Values["namespace/snapshot-six"] != "six" {
		t.Fatalf("snapshot or retained tail data missing: %+v", observed.Values)
	}
	restarted.kill()
	// Reopen the same local directory while its newest durable snapshot still
	// carries the remote producer's pair. Both file-store Open and FSM Restore
	// must apply the manifest map again, without rewriting local identity.
	delete(processes, restarted.spec.NodeID)
	reopened := startAuthorityHCProcess(t, lagging.spec)
	processes[reopened.spec.NodeID] = reopened
	if result := mustAuthorityHCCall(t, leader, authorityHCRequest{Op: "transact", Domain: "writer-lease", Payload: `{"key":"snapshot-seven","value":"seven"}`}); result.Error != "" {
		t.Fatalf("append after producer snapshot reopen: %+v", result)
	}
	waitAuthorityHCConverged(t, processes, 7, 20*time.Second)
	for name, expected := range localMarkers {
		raw, err := os.ReadFile(filepath.Join(lagging.spec.Directory, hashicorpStateDirName, name))
		if err != nil || !bytes.Equal(raw, expected) {
			t.Fatalf("local marker %s changed on foreign producer restore: %v", name, err)
		}
	}
	final := mustAuthorityHCStatus(t, reopened)
	if final.Status.PeerNodeID != lagging.spec.PeerNodeID || final.Values["writer-lease/snapshot-seven"] != "seven" || final.Values["namespace/snapshot-four"] != "four" {
		t.Fatalf("remote producer snapshot reopen lost local identity or state: %+v", final)
	}
	t.Logf("producer=%s peer=%s receiver=%s peer=%s applied=%d restores=%v", leader.spec.NodeID, leader.spec.PeerNodeID, restarted.spec.NodeID, restarted.spec.PeerNodeID, observed.Status.Applied, observed.Restores)
}
