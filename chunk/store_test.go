package chunk

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/gzipfs/backend"
	"github.com/lfhy/gzipfs/codec"
)

func TestStoreDeduplicatesAndReads(t *testing.T) {
	store := &Store{Backend: backend.NewMemory(), Codec: mustGzip(t)}
	input := bytes.Repeat([]byte("same chunk "), 1000)
	first, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if first.Hash != second.Hash || first.StoredSize != second.StoredSize {
		t.Fatalf("dedup references differ: %+v %+v", first, second)
	}
	var output bytes.Buffer
	if err := store.Get(context.Background(), first, &output); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, output.Bytes()) {
		t.Fatal("chunk round trip mismatch")
	}
}

func TestFastHashKeepsContentAddressKeyShape(t *testing.T) {
	hash := FastHash([]byte("gzipfs"))
	if len(hash) != 64 {
		t.Fatalf("fast hash length = %d, want 64", len(hash))
	}
	if _, err := Key(hash); err != nil {
		t.Fatalf("fast hash is not a valid chunk key: %v", err)
	}
}

func mustGzip(t *testing.T) codec.Codec {
	t.Helper()
	value, err := codec.NewGzip(0)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
