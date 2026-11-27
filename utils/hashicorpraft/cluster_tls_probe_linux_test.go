//go:build linux

package hashicorpraft_test

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	hashicorpraft "github.com/lfhy/compactfs/utils/hashicorpraft"
)

// A dead-first address is deliberately still reachable as plaintext. The live
// TLS endpoint is a test peer, not an additional production Raft qualification.
func TestForeignClusterProbeSkipsExitedProcess(t *testing.T) {
	fixture := buildTLSFixture(t, t.TempDir(), []string{"dead", "live"})
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var contacts atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := dead.Accept()
		if err == nil {
			contacts.Add(1)
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			_, _ = conn.Write([]byte("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n"))
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() { _ = dead.Close(); <-done })
	exited := make(chan struct{})
	close(exited)
	liveAddr := rejectedTLSProbeEndpoint(t, fixture, "live")
	nodes := []*processNode{
		{spec: nodeSpec{ID: "dead", Bind: dead.Addr().String()}, done: exited},
		{spec: nodeSpec{ID: "live", Bind: liveAddr}, done: make(chan struct{})},
	}
	if err := probeForeignCluster(t, nodes, fixture); !errors.Is(err, hashicorpraft.ErrTransportIdentity) {
		t.Fatalf("live target rejection: %v", err)
	}
	if got := contacts.Load(); got != 0 {
		t.Fatalf("contacted exited process endpoint %d times", got)
	}
}

func TestForeignClusterProbeRejectsWrongTargetCertificate(t *testing.T) {
	fixture := buildTLSFixture(t, t.TempDir(), []string{"live"})
	addr := rejectedTLSProbeEndpoint(t, fixture, "live")
	fixture.pins["live"] = strings.Repeat("0", 64)
	err := probeForeignClusterTargets(t, []tlsProbeTarget{{ID: "live", Address: addr}}, fixture)
	if err == nil || errors.Is(err, hashicorpraft.ErrTransportIdentity) {
		t.Fatalf("wrong server pin counted as identity rejection: %v", err)
	}
}

func rejectedTLSProbeEndpoint(t *testing.T, fixture tlsFixture, id string) string {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(filepath.Join(filepath.Dir(fixture.caFile), id+".crt"), filepath.Join(filepath.Dir(fixture.caFile), id+".key"))
	if err != nil {
		t.Fatal(err)
	}
	pem, err := os.ReadFile(fixture.caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		t.Fatal("invalid fixture CA")
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	pin := fixture.pins[id]
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		// Write a complete hello just as the real transport does before verifyPeer.
		payload, _ := json.Marshal(map[string]any{"format": "compactfs-hashicorp-raft-transport", "version": 1, "node_id": id, "cert_fingerprint": pin})
		frame := append([]byte("CPFS-RFT1"), make([]byte, 4)...)
		binary.BigEndian.PutUint32(frame[len("CPFS-RFT1"):], uint32(len(payload)))
		if _, err := conn.Write(append(frame, payload...)); err != nil {
			return
		}
		header := make([]byte, len("CPFS-RFT1")+4)
		if _, err := io.ReadFull(conn, header); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(header[len("CPFS-RFT1"):])
		if size == 0 || size > 8192 {
			return
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		var hello struct {
			Cluster string `json:"cluster_id"`
		}
		if json.Unmarshal(body, &hello) != nil || hello.Cluster != "other-cluster" {
			return
		}
		// No sentinel: this test endpoint deliberately rejects the foreign hello.
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("probe endpoint did not exit")
		}
	})
	return listener.Addr().String()
}
