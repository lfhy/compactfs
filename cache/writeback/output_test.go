package writeback

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenReclaimsAbandonedCodecOutputs(t *testing.T) {
	root := t.TempDir()
	shard := filepath.Join(root, "ab")
	if err := os.Mkdir(shard, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(shard, ".codec-output-disconnected")
	if err := os.WriteFile(path, []byte("unpublished encoded bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := Open(root, 1<<20, "test-metadata")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("abandoned output retained: %v", err)
	}
	if store.Stats().UsedBytes != 0 {
		t.Fatal("abandoned output was treated as durable raw data")
	}
}
