//go:build linux

package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestAuthMigrationSourceCheckpointFIFORefusesWithoutWriter(t *testing.T) {
	root := t.TempDir()
	fifo := filepath.Join(root, "source-fifo")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	// A direct read with no FIFO writer must finish promptly. On failure the
	// owned writer below releases a bad blocking open so the test still joins.
	result := make(chan error, 1)
	go func() { _, err := readAuthMigrationSourceRegular(context.Background(), fifo, 1024); result <- err }()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("FIFO was accepted as regular input")
		}
	case <-time.After(time.Second):
		writer, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err == nil {
			_ = writer.Close()
		}
		select {
		case <-result:
		case <-time.After(time.Second):
			t.Fatal("FIFO read did not join after owned unblock")
		}
		t.Fatal("FIFO read waited for a writer")
	}
	// Output refusal is checked BEFORE reading even a FIFO credential path.
	existing := filepath.Join(root, "existing.db")
	saved := []byte("existing-user-bytes")
	if err := os.WriteFile(existing, saved, 0600); err != nil {
		t.Fatal(err)
	}
	c := &authMigrationSourceCommand{action: "checkpoint", config: fifo, captureFile: fifo, out: existing, timeout: time.Second}
	var stdout bytes.Buffer
	if err := c.run(context.Background(), &stdout); err == nil || errors.Is(err, context.DeadlineExceeded) || stdout.Len() != 0 {
		t.Fatalf("output preflight did not precede FIFO input: %v", err)
	}
	after, err := os.ReadFile(existing)
	if err != nil || !bytes.Equal(after, saved) {
		t.Fatal("existing output changed")
	}
}
