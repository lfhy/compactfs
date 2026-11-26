package hashicorpraft

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func transportFactoryListener(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func assertTransportFactoryListenerClosed(t *testing.T, listener *net.TCPListener) {
	t.Helper()
	if err := listener.SetDeadline(time.Now()); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	conn, err := listener.Accept()
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, net.ErrClosed) {
		t.Fatalf("factory listener was not closed: %v", err)
	}
}

func TestSecureTransportListenFactoryOwnsAuthenticatedListener(t *testing.T) {
	ca := newTestAuthority(t)
	serverCert, serverPin := ca.issue(t, "server")
	clientCert, clientPin := ca.issue(t, "client")
	serverListener := transportFactoryListener(t)
	clientListener := transportFactoryListener(t)
	serverAddress, clientAddress := serverListener.Addr().String(), clientListener.Addr().String()
	members := []Member{{ID: "server", Address: serverAddress}, {ID: "client", Address: clientAddress}}
	pins := map[string]string{"server": serverPin, "client": clientPin}
	cfg := *secureConfig(t, ca, serverCert, pins)
	calls := 0
	cfg.Listen = func(network, address string) (net.Listener, error) {
		calls++
		if network != "tcp" || address != serverAddress {
			return nil, errors.New("factory received different network or bind address")
		}
		return serverListener, nil
	}
	// The address stays occupied throughout setup. Success requires adopting
	// this listener rather than closing it and attempting another Listen.
	server, err := newSecureStream(cfg, serverAddress, serverAddress, members,
		"server", "cluster", "group", "incarnation", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if calls != 1 || server.Listener != serverListener {
		t.Fatal("transport did not adopt exactly one factory listener")
	}
	client, err := newSecureStreamFromListener(clientListener, *secureConfig(t, ca, clientCert, pins), clientAddress, members,
		"client", "cluster", "group", "incarnation", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	accepted := make(chan error, 1)
	go func() {
		conn, err := server.Accept()
		if err != nil {
			accepted <- err
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		var body [1]byte
		_, err = io.ReadFull(conn, body[:])
		if err == nil && body[0] != 42 {
			err = errors.New("authenticated stream returned different bytes")
		}
		accepted <- err
	}()
	conn, err := client.Dial(raft.ServerAddress(serverAddress), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte{42}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-accepted:
		if err != nil {
			t.Fatalf("authenticated factory listener: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("authenticated factory listener did not accept")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	assertTransportFactoryListenerClosed(t, serverListener)
}

func TestSecureTransportListenFactoryErrorClosesListener(t *testing.T) {
	listener := transportFactoryListener(t)
	want := errors.New("listener factory failure")
	cfg := SecureTransport{Listen: func(string, string) (net.Listener, error) { return listener, want }}
	stream, err := newSecureStream(cfg, listener.Addr().String(), "", nil, "", "", "", "", 0, 0, nil)
	if stream != nil || err != want {
		t.Fatalf("factory error was not preserved: %v", err)
	}
	assertTransportFactoryListenerClosed(t, listener)
}

func TestSecureTransportListenFactoryNilListenerRejected(t *testing.T) {
	calls := 0
	cfg := SecureTransport{Listen: func(string, string) (net.Listener, error) {
		calls++
		return nil, nil
	}}
	stream, err := newSecureStream(cfg, "127.0.0.1:0", "", nil, "", "", "", "", 0, 0, nil)
	if calls != 1 || stream != nil || err == nil || !strings.Contains(err.Error(), "nil listener") {
		t.Fatalf("nil factory listener was not rejected: calls=%d err=%v", calls, err)
	}
}

func TestSecureTransportListenFactoryInvalidIdentityClosesListener(t *testing.T) {
	listener := transportFactoryListener(t)
	calls := 0
	cfg := SecureTransport{Listen: func(string, string) (net.Listener, error) {
		calls++
		return listener, nil
	}}
	stream, err := newSecureStream(cfg, listener.Addr().String(), "", nil, "", "", "", "", 0, 0, nil)
	if calls != 1 || stream != nil || !errors.Is(err, ErrTransportIdentity) {
		t.Fatalf("invalid mutual-TLS identity was not rejected: calls=%d err=%v", calls, err)
	}
	assertTransportFactoryListenerClosed(t, listener)
}

func TestSecureTransportDefaultListenKeepsOccupiedAddress(t *testing.T) {
	listener := transportFactoryListener(t)
	stream, err := newSecureStream(SecureTransport{}, listener.Addr().String(), "", nil, "", "", "", "", 0, 0, nil)
	if stream != nil || !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("default listener did not retain net.Listen bind failure: %v", err)
	}
}

// The factory is runtime wiring, never a new serialized transport field.
func TestSecureTransportListenFactoryIsRuntimeOnly(t *testing.T) {
	cfg := SecureTransport{Listen: func(string, string) (net.Listener, error) {
		t.Fatal("serialization invoked listener factory")
		return nil, nil
	}}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("runtime factory broke transport serialization: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, exists := fields["Listen"]; exists {
		t.Fatal("runtime factory became a serialized transport field")
	}
}
