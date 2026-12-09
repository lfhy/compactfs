package backend

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// A replacement member can be initialized while other workers are staging
// object writes. Staging files are not committed objects and must not make the
// namespace look foreign.
func TestArrayInitializeMemberIgnoresLocalStagingFiles(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	directories := make([]string, 2)
	members := make([]ArrayMember, 2)
	for i := range directories {
		directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
		local, err := NewLocal(directories[i])
		if err != nil {
			t.Fatal(err)
		}
		members[i] = ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local}
	}
	a, err := NewArray(ctx, ArrayOptions{ID: "initialize-staging", Level: "raid1", TempDir: t.TempDir(), Members: members})
	if err != nil {
		t.Fatal(err)
	}
	key := "chunks/staging-init"
	payload := arrayRebuildPayload(key, 4097)
	if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
		t.Fatal(err)
	}
	objects := filepath.Join(directories[0], filepath.FromSlash(arrayPrefix+"objects"))
	if err := os.MkdirAll(objects, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".compactfs-put-123", ".compactfs-import-456"} {
		if err := os.WriteFile(filepath.Join(objects, name), []byte("partial"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Repair(ctx, key); err != nil {
		t.Fatalf("repair with local staging files: %v", err)
	}
	if got := readArray(t, a, key); !bytes.Equal(got, payload) {
		t.Fatal("repaired object readback differs")
	}
}
