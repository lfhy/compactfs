package files

import (
	"bytes"
	"context"
	"testing"
)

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
