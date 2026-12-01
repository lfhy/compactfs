package hashicorpraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestCapabilityFrameRoundTripAndCanonicalValidation(t *testing.T) {
	want := []Capability{{Name: "compactfs.authority.migration-fence", Version: 1}}
	frame, err := encodeCapabilityPayload(capabilityProbeResponse{
		Format: capabilityFrameFormat, Version: CapabilityVersion,
		NodeID: "node-2", Capabilities: want,
	}, false)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := readCapabilityPayload(bytes.NewReader(frame))
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeCapabilityResponse(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.NodeID != "node-2" || !capabilitiesEqual(got.Capabilities, want) {
		t.Fatalf("decoded response = %#v, want node-2/%#v", got, want)
	}

	valid := `{"format":"compactfs-hashicorp-raft-capability","version":1,"node_id":"node-2","capabilities":[{"name":"compactfs.authority.migration-fence","version":1}]}`
	for _, test := range []struct {
		name string
		raw  string
	}{
		{name: "unknown field", raw: valid[:len(valid)-1] + `,"extra":true}`},
		{name: "trailing data", raw: valid + " {}"},
		{name: "noncanonical spacing", raw: `{"format": "compactfs-hashicorp-raft-capability","version":1,"node_id":"node-2","capabilities":[{"name":"compactfs.authority.migration-fence","version":1}]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := decodeCapabilityResponse([]byte(test.raw)); !errors.Is(err, ErrCapabilityMismatch) {
				t.Fatalf("decode error = %v, want %v", err, ErrCapabilityMismatch)
			}
		})
	}

	oversized := bytes.Repeat([]byte{'x'}, maxCapabilityFrameBytes+1)
	if _, err := encodeCapabilityPayload(struct {
		Payload string `json:"payload"`
	}{Payload: string(oversized)}, false); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("oversized frame error = %v, want %v", err, ErrCapabilityMismatch)
	}
	badLength := make([]byte, len(capabilityFrameMagic)+4)
	copy(badLength, capabilityFrameMagic)
	binary.BigEndian.PutUint32(badLength[len(capabilityFrameMagic):], maxCapabilityFrameBytes+1)
	if _, err := readCapabilityPayload(bytes.NewReader(badLength)); !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("oversized length error = %v, want %v", err, ErrCapabilityMismatch)
	}
}

func TestCapabilityProbeRejectsNoncanonicalRequest(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- (&secureStream{localNodeID: "node-2"}).handleCapabilityProbe(server) }()
	request := []byte(`{"format":"compactfs-hashicorp-raft-capability", "version":1}`)
	frame := append([]byte(capabilityFrameMagic), 0, 0, 0, byte(len(request)))
	frame = append(frame, request...)
	if _, err := client.Write(frame); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, ErrCapabilityMismatch) {
		t.Fatalf("noncanonical request error = %v, want %v", err, ErrCapabilityMismatch)
	}
}

func TestCapabilityConnPreservesFirstRaftByte(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go func() {
		_, _ = client.Write([]byte{0x02})
		_ = client.Close()
	}()
	conn := &capabilityConn{Conn: server, stream: &secureStream{}}
	first := make([]byte, 1)
	if _, err := io.ReadFull(conn, first); err != nil || first[0] != 0x02 {
		t.Fatalf("first byte = %#x, err=%v", first, err)
	}
	second := make([]byte, 1)
	if _, err := io.ReadFull(conn, second); !errors.Is(err, io.EOF) {
		t.Fatalf("second byte = %#x, err=%v", second, err)
	}
}

func TestSecureStreamCapabilityProbeRoundTrip(t *testing.T) {
	ca := newTestAuthority(t)
	cert1, fp1 := ca.issue(t, "node-1")
	cert2, fp2 := ca.issue(t, "node-2")
	clientListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer clientListener.Close()
	serverListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer serverListener.Close()
	addr1, addr2 := clientListener.Addr().String(), serverListener.Addr().String()
	members := []Member{{ID: "node-1", Address: addr1}, {ID: "node-2", Address: addr2}}
	pins := map[string]string{"node-1": fp1, "node-2": fp2}
	server, err := newSecureStreamFromListener(serverListener, *secureConfig(t, ca, cert2, pins), addr2, members,
		"node-2", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	server.capabilities = []Capability{{Name: "compactfs.authority.migration-fence", Version: 1}}
	clientStream, err := newSecureStreamFromListener(clientListener, *secureConfig(t, ca, cert1, pins), addr1, members,
		"node-1", "cluster-a", "group-a", "inc-1", 3, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer clientStream.Close()
	accepted := make(chan error, 1)
	go func() {
		conn, acceptErr := server.Accept()
		if acceptErr == nil {
			var first [1]byte
			_, acceptErr = conn.Read(first[:])
			_ = conn.Close()
		}
		accepted <- acceptErr
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	got, err := clientStream.capabilityProbe(ctx, addr2)
	if err != nil {
		t.Fatalf("capability probe: %v", err)
	}
	if got.NodeID != "node-2" || !capabilitiesEqual(got.Capabilities, server.capabilities) {
		t.Fatalf("probe response = %#v", got)
	}
	_ = server.Close()
	select {
	case err := <-accepted:
		if err != nil && !errors.Is(err, io.EOF) {
			t.Fatalf("accept loop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("accept loop did not stop")
	}
}

func TestCapabilityRequestEncodingIsCanonical(t *testing.T) {
	frame, err := encodeCapabilityPayload(struct {
		Format  string `json:"format"`
		Version uint32 `json:"version"`
	}{Format: capabilityFrameFormat, Version: CapabilityVersion}, true)
	if err != nil {
		t.Fatal(err)
	}
	if frame[0] != capabilityFrameMarker {
		t.Fatalf("frame marker = %#x, want %#x", frame[0], capabilityFrameMarker)
	}
	raw, err := readCapabilityPayload(bytes.NewReader(frame[1:]))
	if err != nil {
		t.Fatal(err)
	}
	var request struct {
		Format  string `json:"format"`
		Version uint32 `json:"version"`
	}
	if err := json.Unmarshal(raw, &request); err != nil {
		t.Fatal(err)
	}
	canonical, _ := json.Marshal(request)
	if !bytes.Equal(raw, canonical) {
		t.Fatalf("request bytes are not canonical: %s != %s", raw, canonical)
	}
	if request.Format != capabilityFrameFormat || request.Version != CapabilityVersion {
		t.Fatalf("request = %#v", request)
	}
	if len(frame) > maxCapabilityFrameBytes+len(capabilityFrameMagic)+5 {
		t.Fatalf("unexpectedly large request frame: %d", len(frame))
	}
}
