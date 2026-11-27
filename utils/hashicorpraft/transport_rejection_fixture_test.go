package hashicorpraft

import (
	"crypto/tls"
	"encoding/hex"
	"errors"
	"net"
	"testing"
	"time"
)

func TestRejectionFingerprintAlwaysChanges(t *testing.T) {
	for prefix := 0; prefix < 256; prefix++ {
		original := make([]byte, 32)
		original[0] = byte(prefix)
		fp := hex.EncodeToString(original)
		changed := alteredTestFingerprint(t, fp)
		if changed == fp {
			t.Fatalf("fingerprint prefix %02x was unchanged", prefix)
		}
		decoded, err := hex.DecodeString(changed)
		if err != nil || len(decoded) != len(original) {
			t.Fatalf("invalid changed fingerprint: %q %v", changed, err)
		}
	}
}

func TestRejectionDecisionTimeoutIsNotAcceptance(t *testing.T) {
	ca := newTestAuthority(t)
	client, fp1 := ca.issue(t, "client")
	server, fp2 := ca.issue(t, "server")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		raw, err := listener.Accept()
		if err != nil {
			return
		}
		defer raw.Close()
		conn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{server}, ClientCAs: ca.pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12})
		_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
		if conn.Handshake() != nil {
			return
		}
		hello := transportHello{Format: transportHelloFormat, Version: transportHelloVersion, ClusterID: "cluster", NodeID: "server", CertFingerprint: fp2}
		frame, _ := encodeTransportHello(hello)
		if _, err := conn.Write(frame); err != nil {
			return
		}
		if _, err := readTransportHelloFrame(conn); err != nil {
			return
		}
		<-release // Neither Accept nor an identity rejection has completed.
	}()
	t.Cleanup(func() {
		close(release)
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("timeout fixture did not exit")
		}
	})
	config := &tls.Config{Certificates: []tls.Certificate{client}, RootCAs: ca.pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	hello := transportHello{Format: transportHelloFormat, Version: transportHelloVersion, ClusterID: "cluster", NodeID: "client", CertFingerprint: fp1}
	err = expectRejected(t, listener.Addr().String(), config, hello)
	var timeout net.Error
	if err == nil || errors.Is(err, ErrTransportIdentity) || !errors.As(err, &timeout) || !timeout.Timeout() {
		t.Fatalf("incomplete identity decision is not a timeout: %v", err)
	}
}
