//go:build linux

package backend

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// 在输入流的第二次读取处停止，此时前半段已交给真实文件，后半段尚未交给后端。
type interruptedLocalInput struct{ sent bool }

func (r *interruptedLocalInput) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(p, []byte("first-half")), nil
	}
	fmt.Println("STAGING")
	time.Sleep(time.Minute)
	return 0, io.ErrUnexpectedEOF
}

// 仅在当前测试目录支持无名文件、描述符读回和不可覆盖链接时检查该路径。
func requireUnnamedVolume(t *testing.T, dir string) {
	t.Helper()
	f, err := unix.Open(dir, unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0600)
	if err != nil {
		if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EISDIR) || errors.Is(err, unix.EPERM) || errors.Is(err, unix.ENOSYS) {
			t.Skipf("no unnamed files: %v", err)
		}
		t.Fatal(err)
	}
	src, err := os.Open("/proc/self/fd/" + strconv.Itoa(f))
	if e := unix.Close(f); e != nil {
		t.Fatal(e)
	}
	if err != nil {
		t.Skipf("fd reopening: %v", err)
	}
	defer src.Close()
	probe := filepath.Join(dir, "capability")
	if handled, err := linkOpenFile(src, probe); !handled {
		t.Skip("no descriptor link")
	} else if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(probe); err != nil {
		t.Fatal(err)
	}
}

func TestLocalInterruptedImmutableLeavesNoTemporaryName(t *testing.T) {
	const variable = "CPFS_PRIVATE_PUT_CHILD_DIR"
	const key = "chunks/xxh3-128/ab/cc/value"
	if dir := os.Getenv(variable); dir != "" {
		if b, e := os.ReadFile(filepath.Join(dir, "owned")); e != nil || string(b) != "private staging test" {
			t.Fatal("missing marker")
		}
		backend, err := NewLocal(filepath.Join(dir, "objects"))
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal(backend.PutImmutable(t.Context(), key, &interruptedLocalInput{}, -1))
		return
	}
	root := t.TempDir()
	requireUnnamedVolume(t, root)
	if e := os.WriteFile(filepath.Join(root, "owned"), []byte("private staging test"), 0600); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	proc := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLocalInterruptedImmutableLeavesNoTemporaryName$")
	proc.Env = append(os.Environ(), variable+"="+root)
	proc.Stderr = os.Stderr
	ch, e := proc.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	if e = proc.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if proc.ProcessState == nil {
			_ = proc.Process.Kill()
			_ = proc.Wait()
		}
	}()
	if line, e := bufio.NewReader(ch).ReadString('\n'); e != nil || line != "STAGING\n" {
		t.Fatalf("staging marker: %q %v", line, e)
	}
	if e := proc.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	var killed *exec.ExitError
	if e := proc.Wait(); !errors.As(e, &killed) || ctx.Err() != nil {
		t.Fatalf("child exit: %v", e)
	}
	target := filepath.Join(root, "objects", filepath.Dir(key))
	entries, err := os.ReadDir(target)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("unexpected entries after interrupt: %d, first=%s", len(entries), entries[0].Name())
	}
	// 同一个键应能重新发布；随后遇到重复发布时原内容必须保持。
	local, err := NewLocal(filepath.Join(root, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("complete")
	if e := local.PutImmutable(t.Context(), key, bytes.NewReader(payload), int64(len(payload))); e != nil {
		t.Fatal(e)
	}
	if e := local.PutImmutable(t.Context(), key, bytes.NewReader([]byte("other")), 5); !errors.Is(e, ErrExists) {
		t.Fatalf("duplicate: %v", e)
	}
	got, e := os.ReadFile(filepath.Join(root, "objects", key))
	if e != nil || !bytes.Equal(got, payload) {
		t.Fatalf("saved payload: %v", e)
	}
}
