package files

import (
	"errors"
	"syscall"
	"testing"
)

func TestRemoteMaxIOReturnsNegotiatedVolumeBound(t *testing.T) {
	var nilClient *Client
	if got := nilClient.RemoteMaxIO(); got != 0 {
		t.Fatalf("nil RemoteMaxIO()=%d, want 0", got)
	}
	client := &Client{info: VolumeInfo{MaxIO: 4 << 20}}
	if got := client.RemoteMaxIO(); got != 4<<20 {
		t.Fatalf("RemoteMaxIO()=%d, want %d", got, 4<<20)
	}
}

func TestReconnectRejectsMaxIOChange(t *testing.T) {
	f := newReconnectFixture(t, func(v *VolumeInfo, _ *ClientConfig) { v.MaxIO = 4 << 20 })
	v := *f.volume.Load()
	v.MaxIO = 2 << 20
	f.volume.Store(&v)
	f.disconnect()
	if _, err := f.client.GetAttr(t.Context(), 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("changed MaxIO accepted across reconnect: %v", err)
	}
	if got := f.client.RemoteMaxIO(); got != 4<<20 {
		t.Fatalf("client MaxIO changed after rejected reconnect: got %d", got)
	}
}
