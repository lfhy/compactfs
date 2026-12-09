//go:build linux

package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpenMetaAuditLoggerRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.log")
	if err := os.WriteFile(target, []byte("keep\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "audit.log")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if logger, err := openMetaAuditLogger(link, "meta-1"); err == nil {
		_ = logger.Close()
		t.Fatal("audit logger followed a symlink")
	}
	raw, err := os.ReadFile(target)
	if err != nil || string(raw) != "keep\n" {
		t.Fatalf("target changed: %q err=%v", raw, err)
	}
}
