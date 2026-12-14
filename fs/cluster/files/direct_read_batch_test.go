package files

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestRawReadTransferFastPathRequiresCanonicalIdentity(t *testing.T) {
	base := chunk.Ref{Hash: "raw-hash", RawSize: 32, StoredSize: 32, Codec: "raw", EncodedHash: "raw-hash"}
	if !rawReadVerifiedByTransfer(base) {
		t.Fatal("canonical raw transfer was not recognized")
	}
	for name, ref := range map[string]chunk.Ref{
		"encoded hash missing": {Hash: base.Hash, RawSize: base.RawSize, StoredSize: base.StoredSize, Codec: base.Codec},
		"encoded hash differs": {Hash: base.Hash, RawSize: base.RawSize, StoredSize: base.StoredSize, Codec: base.Codec, EncodedHash: "other"},
		"stored size differs":  {Hash: base.Hash, RawSize: base.RawSize, StoredSize: base.StoredSize - 1, Codec: base.Codec, EncodedHash: base.Hash},
		"compressed":           {Hash: base.Hash, RawSize: base.RawSize, StoredSize: base.StoredSize - 1, Codec: "gzip", EncodedHash: "other"},
	} {
		if rawReadVerifiedByTransfer(ref) {
			t.Fatalf("%s incorrectly selected raw transfer fast path", name)
		}
	}
}

func TestDirectReadBatchCombinesFixedWindows(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	observed := observeDirectRPCs(t, f)
	if !f.client.HasDirectReadBatch() {
		t.Fatal("fixed direct fixture did not advertise batched reads")
	}
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "direct-read-batch", 0)
	if err != nil {
		t.Fatal(err)
	}
	chunkSize := f.client.ChunkSize()
	payload := make([]byte, 3*chunkSize)
	for i := range payload {
		payload[i] = byte(i/chunkSize + 1)
	}
	if n, err := file.WriteAt(ctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	before := observed.snapshot()
	got := make([]byte, len(payload))
	n, err := file.ReadAt(ctx, got, 0)
	if err != nil || n != len(got) {
		t.Fatalf("read: n=%d err=%v", n, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("batched direct read returned corrupted data")
	}
	after := observed.snapshot()
	if got := after["direct.read"] - before["direct.read"]; got != 1 {
		t.Fatalf("read issued %d direct.read calls, want one batched plan", got)
	}
}
