//go:build linux

package server

import (
	"errors"
	"net"
	"testing"
	"time"
)

// SetBlocked is a control-plane operation. It must remain responsive even if
// a newly accepted connection is waiting for a slow backend dial; otherwise a
// partition test can spend its timeout behind an unrelated relay connection.
func TestMetaPartitionRelaySetBlockedDoesNotWaitForBackendDial(t *testing.T) {
	relay := newMetaPartitionRelay(t, "unused")
	defer relay.Close()
	started := make(chan struct{})
	release := make(chan struct{})
	relay.mu.Lock()
	relay.dial = func(string) (net.Conn, error) {
		close(started)
		<-release
		return nil, errors.New("dial released")
	}
	relay.mu.Unlock()

	external, err := net.Dial("tcp", relay.Address())
	if err != nil {
		t.Fatal(err)
	}
	defer external.Close()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("relay did not start the backend dial")
	}

	done := make(chan struct{})
	go func() {
		relay.SetBlocked(true)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		close(release)
		t.Fatal("SetBlocked waited for backend dial")
	}
	close(release)
}
