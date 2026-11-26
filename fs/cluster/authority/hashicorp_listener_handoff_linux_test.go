//go:build linux

package authority

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// Keeping the parent's listener open makes a close/rebind implementation fail
// deterministically. A real helper must consume the inherited FD, including on
// restart, while an unrelated listener can never claim the configured endpoint.
func TestAuthorityHashiCorpRetainedListenerHandoff(t *testing.T) {
	root := t.TempDir()
	const id = "retained-listener"
	fixture := buildAuthorityHCTestTLS(t, root, []string{id})
	listener := reserveAuthorityHCListener(t)
	address := listener.Addr().String()
	directory := filepath.Join(root, id)
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	spec := authorityHCProcessSpec{
		Directory: directory, ClusterID: "retained-listener-test", NodeID: id,
		PeerNodeID: "raft:retained-listener-test", Incarnation: "retained-generation",
		Epoch: 1, GroupID: "retained-group", Generation: 1,
		Bind: address, Advertise: address,
		Members:  []hashicorpraft.Member{{ID: id, Address: address}},
		CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"),
		CAFile: fixture.caFile, Peers: fixture.pins, listener: listener,
	}
	assertReserved := func() {
		t.Helper()
		other, err := net.Listen("tcp", address)
		if err == nil {
			_ = other.Close()
			t.Fatal("reserved endpoint could be stolen")
		}
	}
	assertReserved()
	for attempt := 0; attempt < 2; attempt++ {
		process := startAuthorityHCProcess(t, spec)
		leader := waitAuthorityHCLeader(t, map[string]*authorityHCProcess{id: process}, 20*time.Second)
		response := mustAuthorityHCCall(t, leader, authorityHCRequest{
			Op: "transact", Domain: "namespace", Payload: `{"key":"handoff","value":"durable"}`,
		})
		if response.Error != "" || response.Result == nil || response.Result.Sequence != uint64(attempt+1) {
			t.Fatalf("attempt %d transaction: %+v", attempt, response)
		}
		assertReserved()
		process.kill()
		assertReserved()
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("endpoint leaked after all owners closed: %v", err)
	}
	_ = reclaimed.Close()
}
