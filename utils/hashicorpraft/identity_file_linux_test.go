//go:build linux

package hashicorpraft

import (
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestIdentityFileKeepsOpenedInodeAfterReplacement(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, identityFile)
	if err := os.WriteFile(path, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	file, _, err := openHashiCorpRegularFile(path, 64)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if err := os.Rename(path, path+".old"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("after"), 0600); err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != "before" {
		t.Fatalf("opened identity inode changed after replacement: %q", raw)
	}
}
