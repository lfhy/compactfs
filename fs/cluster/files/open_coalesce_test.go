package files

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/option"
)

// openWholeFileStorage drives the production Open path (the same one used by
// FUSE/Afero/NBD) against a live httptest cluster endpoint. It proves the
// option is applied to the client instead of only being stored.
func openWholeFileStorage(t testing.TB, f *directFixture, oldPeer bool) (Storage, error) {
	t.Helper()
	return openWholeFileStorageConfig(t, f, oldPeer, &option.WholeFileCoalesceConfig{Window: 5 * time.Millisecond, MaxItems: 4})
}

func openWholeFileStorageConfig(t testing.TB, f *directFixture, oldPeer bool, coalesce *option.WholeFileCoalesceConfig) (Storage, error) {
	t.Helper()
	h, rpc, _ := newWholeFileServer(t, f, oldPeer, nil)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		h.Close()
	})
	return Open(t.Context(), option.Config{}, option.WithRemote(option.RemoteConfig{
		Server: h.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret,
		WholeFileCoalesce: coalesce,
	}))
}

func TestOpenAppliesWholeFileCoalescingPolicy(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	storage, err := openWholeFileStorage(t, f.files, false)
	if err != nil {
		t.Fatal(err)
	}
	client, ok := storage.(*Client)
	if !ok {
		_ = storage.Close()
		t.Fatalf("remote open returned %T, want *Client", storage)
	}
	if client.coalescer.Load() == nil {
		_ = storage.Close()
		t.Fatal("Open stored the coalescing policy but did not enable the per-client lane")
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestOpenRefusesCoalescingWithoutServerCapability(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	storage, err := openWholeFileStorage(t, f.files, true)
	if storage != nil {
		_ = storage.Close()
		t.Fatal("Open returned a storage handle for an unsupported coalescing policy")
	}
	if !errors.Is(err, syscall.ENOTSUP) {
		t.Fatalf("Open error = %v, want ENOTSUP from the missing whole-file batch capability", err)
	}
}

func TestOpenDegradesOptionalCoalescingWithoutServerCapability(t *testing.T) {
	f := newConsensusFixture(t, false, true, true, nil)
	storage, err := openWholeFileStorageConfig(t, f.files, true, &option.WholeFileCoalesceConfig{
		Window: 5 * time.Millisecond, MaxItems: 4, Optional: true,
	})
	if err != nil {
		t.Fatalf("optional coalescing failed Open against an old peer: %v", err)
	}
	client, ok := storage.(*Client)
	if !ok {
		_ = storage.Close()
		t.Fatalf("remote open returned %T, want *Client", storage)
	}
	if client.coalescer.Load() != nil {
		_ = storage.Close()
		t.Fatal("optional coalescing installed a lane without server capability")
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
