package backend

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const legacyArrayWriterRevision = "94f72f7671cfc6cba5199770877f5dc461120419"

// TestLegacyArrayWriterOverwritesNewCommitNegative is an opt-in negative
// control. It builds nothing by itself: the legacy helper must be compiled
// against legacyArrayWriterRevision by scripts/verify-array-legacy-writer.sh,
// then passed through CPFS_LEGACY_ARRAY_WRITER. The test proves that a legacy
// writer which ignores the owner marker can overwrite a newer acknowledged
// commit. A failure here means the control no longer demonstrates that gap.
func TestLegacyArrayWriterOverwritesNewCommitNegative(t *testing.T) {
	helper := os.Getenv("CPFS_LEGACY_ARRAY_WRITER")
	if helper == "" {
		t.Skip("set CPFS_LEGACY_ARRAY_WRITER to a helper built from " + legacyArrayWriterRevision)
	}
	if revision := os.Getenv("CPFS_LEGACY_ARRAY_REV"); revision != legacyArrayWriterRevision {
		t.Fatalf("CPFS_LEGACY_ARRAY_REV=%q want %s", revision, legacyArrayWriterRevision)
	}
	firstRoot := t.TempDir()
	secondRoot := t.TempDir()
	first, err := NewLocal(firstRoot)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewLocal(secondRoot)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	const arrayID = "legacy-interop-negative"
	array, err := NewArray(ctx, ArrayOptions{
		ID:       arrayID,
		Level:    "raid1",
		TempDir:  t.TempDir(),
		Members:  []ArrayMember{{ID: "first", Backend: first}, {ID: "second", Backend: second}},
		Parallel: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	const key = "shared-object"
	const newPayload = "payload-from-new-writer"
	const legacyPayload = "payload-from-legacy-94f72f7"
	if err := array.Put(ctx, key, strings.NewReader("seed"), int64(len("seed"))); err != nil {
		t.Fatalf("initialize array object: %v", err)
	}
	if err := array.Delete(ctx, key); err != nil {
		t.Fatalf("clear seed before negative control: %v", err)
	}

	gate := filepath.Join(t.TempDir(), "gate")
	release := filepath.Join(t.TempDir(), "release")
	cmd := exec.Command(helper,
		"-root1", firstRoot,
		"-root2", secondRoot,
		"-id", arrayID,
		"-key", key,
		"-payload", legacyPayload,
		"-gate", gate,
		"-release", release,
	)
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatalf("start legacy writer: %v", err)
	}
	waitGate := time.Now().Add(30 * time.Second)
	for {
		if _, err := os.Stat(gate); err == nil {
			break
		}
		if time.Now().After(waitGate) {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("legacy writer never reached its publication gate\n%s", output.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := array.Put(ctx, key, strings.NewReader(newPayload), int64(len(newPayload))); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("new writer put while legacy writer is gated: %v\n%s", err, output.String())
	}
	if got := readArrayObject(t, ctx, array, key); got != newPayload {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("new writer acknowledgement not readable before legacy release: %q", got)
	}
	if cmd.ProcessState != nil {
		t.Fatalf("legacy writer already exited before release: %v\n%s", cmd.ProcessState, output.String())
	}
	if err := os.WriteFile(release, []byte("publish"), 0600); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("release legacy writer: %v", err)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("legacy writer failed: %v\n%s", err, output.String())
		}
	case <-time.After(90 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("legacy writer did not finish after release\n%s", output.String())
	}
	if got := readArrayObject(t, ctx, array, key); got != legacyPayload {
		t.Fatalf("legacy writer did not overwrite the acknowledged commit: got %q want %q", got, legacyPayload)
	}
	sum := sha256.Sum256([]byte(key))
	recordKey := "cpfs-array/v1/objects/" + hex.EncodeToString(sum[:])
	firstRecord := readBackendObject(t, ctx, first, recordKey)
	secondRecord := readBackendObject(t, ctx, second, recordKey)
	if !bytes.Equal(firstRecord, secondRecord) {
		t.Fatalf("legacy overwrite left divergent commit records: first=%x second=%x", firstRecord, secondRecord)
	}
	t.Logf("legacy writer returned success and restored %q after the new writer acknowledged %q", legacyPayload, newPayload)
}

func readArrayObject(t *testing.T, ctx context.Context, array *Array, key string) string {
	t.Helper()
	reader, err := array.Get(ctx, key)
	if err != nil {
		t.Fatalf("read array object %q: %v", key, err)
	}
	data, err := io.ReadAll(reader)
	closeErr := reader.Close()
	if err != nil {
		t.Fatalf("read array object body %q: %v", key, err)
	}
	if closeErr != nil {
		t.Fatalf("close array object %q: %v", key, closeErr)
	}
	return string(data)
}

func readBackendObject(t *testing.T, ctx context.Context, value Backend, key string) []byte {
	t.Helper()
	reader, err := value.Get(ctx, key)
	if err != nil {
		t.Fatalf("read backend object %q: %v", key, err)
	}
	data, err := io.ReadAll(reader)
	closeErr := reader.Close()
	if err != nil {
		t.Fatalf("read backend object body %q: %v", key, err)
	}
	if closeErr != nil {
		t.Fatalf("close backend object %q: %v", key, closeErr)
	}
	return data
}
