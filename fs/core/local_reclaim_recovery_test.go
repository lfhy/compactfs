package core

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

// 只终止本测试启动并持有的子进程。分别覆盖新元数据已同步但旧块未删除，以及目录同步已完成两个边界。
func TestPrivateLocalReclaimRecovery(t *testing.T) {
	for _, point := range []string{"synced", "deleted"} {
		t.Run(point, func(t *testing.T) {
			root := t.TempDir()
			if e := os.WriteFile(filepath.Join(root, "owned"), []byte(point), 0600); e != nil {
				t.Fatal(e)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPrivateLocalReclaimWorkerChild$")
			child.Env = append(os.Environ(), "CPFS_PRIVATE_TEST_VOLUME="+root)
			child.Stderr = os.Stderr
			out, e := child.StdoutPipe()
			if e != nil {
				t.Fatal(e)
			}
			if e = child.Start(); e != nil {
				t.Fatal(e)
			}
			defer func() {
				if child.ProcessState == nil {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
			}()
			msg, e := bufio.NewReader(out).ReadString('\n')
			if e != nil || strings.TrimSpace(msg) != "DURABLE "+point {
				t.Fatalf("missing boundary: %q %v", msg, e)
			}
			if e = child.Process.Kill(); e != nil {
				t.Fatal(e)
			}
			var exit *exec.ExitError
			if e = child.Wait(); !errors.As(e, &exit) || ctx.Err() != nil {
				t.Fatalf("unexpected child exit %v", e)
			}
			fs, _ := newPrivateTestFS(t, root, false)
			for _, file := range []struct {
				name  string
				value byte
			}{{"keep", 1}, {"replace", 3}} {
				f, e := fs.OpenFile(t.Context(), 1, file.name)
				if e != nil {
					t.Fatal(e)
				}
				readPrivateBlock(t, f, bytes.Repeat([]byte{file.value}, 4096))
				if e = f.Close(t.Context()); e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}

// 子进程在共享块仍被引用、另一块已退休、新块已经确认的状态下等待父进程。
func TestPrivateLocalReclaimWorkerChild(t *testing.T) {
	root := os.Getenv("CPFS_PRIVATE_TEST_VOLUME")
	if root == "" {
		t.Skip("helper process only")
	}
	marker, e := os.ReadFile(filepath.Join(root, "owned"))
	if e != nil || (string(marker) != "synced" && string(marker) != "deleted") {
		t.Fatal("missing test marker")
	}
	fs, _ := newPrivateTestFS(t, root, true)
	g := fs.reclaim
	if e = g.close(); e != nil {
		t.Fatal(e)
	}
	a, e := fs.CreateFile(t.Context(), 1, "keep", 0)
	if e != nil {
		t.Fatal(e)
	}
	b, e := fs.CreateFile(t.Context(), 1, "replace", 0)
	if e != nil {
		t.Fatal(e)
	}
	writePrivateBlock(t, a, bytes.Repeat([]byte{1}, 4096))
	for _, id := range []byte{1, 2, 3} {
		writePrivateBlock(t, b, bytes.Repeat([]byte{id}, 4096))
	}
	if e = a.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = b.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	report := func() { fmt.Println("DURABLE " + string(marker)); time.Sleep(time.Minute) }
	barrier := g.syncMetadata
	g.syncMetadata = func(ctx context.Context) error {
		if err := barrier(ctx); err != nil {
			return err
		}
		if string(marker) == "synced" {
			report()
		}
		return nil
	}
	if e = g.collect(t.Context()); e != nil {
		t.Fatal(e)
	}
	if g.removed.Load() != 1 {
		t.Fatalf("wrong removals %d", g.removed.Load())
	}
	report()
}

// 仅正在删除的内容地址会阻塞重复发布。其他写继续，等待者超时必须可取消。
func TestPrivateLocalReclaimKeyFence(t *testing.T) {
	_, g, _ := privateManual(t)
	first := chunk.Hash([]byte("first"))
	other := chunk.Hash([]byte("second"))
	busy := make(chan struct{})
	g.mu.Lock()
	g.targets = map[string]chan struct{}{first: busy, other: nil}
	g.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := g.protect(ctx, first); !errors.Is(e, context.Canceled) {
		t.Fatalf("canceled reuse: %v", e)
	}
	if e := g.protect(t.Context(), other); e != nil {
		t.Fatal(e)
	}
	if _, ok := g.targets[other]; ok {
		t.Fatal("revived candidate retained")
	}
	close(busy)
	if e := g.protect(t.Context(), first); e != nil {
		t.Fatal(e)
	}
}
