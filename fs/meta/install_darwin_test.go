//go:build darwin

package meta

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// 并发目标只允许一个新库成功。失败者的暂存内容和胜者的目录均必须保留。
func TestDarwinExclusiveMetadataPublish(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "published")
	type result struct {
		path, prior string
		published   bool
		err         error
	}
	const n = 8
	done := make(chan result, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		stage := darwinMetadataFixture(t, root, fmt.Sprintf("stage-%d", i))
		go func() {
			<-start
			prior, ok, e := installMetadata(stage, target, false)
			done <- result{stage, prior, ok, e}
		}()
	}
	close(start)
	winners := 0
	for i := 0; i < n; i++ {
		r := <-done
		if r.prior != "" {
			t.Fatalf("unexpected prior: %q", r.prior)
		}
		if r.published {
			winners++
			if r.err != nil {
				t.Fatal(r.err)
			}
			checkDarwinMetadata(t, target, filepath.Base(r.path))
		} else {
			if !errors.Is(r.err, os.ErrExist) {
				t.Fatalf("conflict: %v", r.err)
			}
			checkDarwinMetadata(t, r.path, filepath.Base(r.path))
		}
	}
	if winners != 1 {
		t.Fatalf("winners=%d", winners)
	}
}

// 重建需要原子交换。冲突发生在交换前和交换后时，分别验证 published 与旧目录位置。
func TestDarwinMetadataRebuildPreservesBothVersions(t *testing.T) {
	for _, mode := range []string{"new", "replace", "swap-failed", "backup-collision", "not-directory"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			temp := t.TempDir()
			stage := darwinMetadataFixture(t, temp, "next")
			target := filepath.Join(root, "old")
			if mode == "not-directory" {
				if e := os.WriteFile(target, []byte("existing"), 0600); e != nil {
					t.Fatal(e)
				}
				prior, ok, e := installMetadata(stage, target, true)
				if e == nil || ok || prior != "" {
					t.Fatalf("wrong target type: %v %q %v", ok, prior, e)
				}
				checkDarwinMetadata(t, stage, "next")
				got, e := os.ReadFile(target)
				if e != nil || string(got) != "existing" {
					t.Fatal("modified regular file")
				}
				return
			}
			if mode != "new" {
				darwinMetadataFixture(t, root, "old")
			}
			if mode == "swap-failed" {
				prior, ok, e := swapMetadataDirectory(filepath.Join(temp, "absent"), target, target+".prev")
				if e == nil || ok || prior != "" {
					t.Fatalf("failed swap: %v %q %v", ok, prior, e)
				}
				checkDarwinMetadata(t, target, "old")
				return
			}
			if mode == "backup-collision" {
				prev := darwinMetadataFixture(t, root, "retained")
				prior, ok, e := swapMetadataDirectory(stage, target, prev)
				if !errors.Is(e, os.ErrExist) || !ok || prior != stage {
					t.Fatalf("collision: %v %q %v", ok, prior, e)
				}
				checkDarwinMetadata(t, prev, "retained")
				checkDarwinMetadata(t, stage, "old")
			} else {
				prior, ok, e := installMetadata(stage, target, true)
				if e != nil || !ok {
					t.Fatalf("publish: %v %v", ok, e)
				}
				if mode == "replace" {
					if !strings.HasPrefix(prior, target+".pre-rebuild-") {
						t.Fatalf("previous: %q", prior)
					}
					checkDarwinMetadata(t, prior, "old")
				} else if prior != "" {
					t.Fatalf("unexpected previous path: %q", prior)
				}
			}
			checkDarwinMetadata(t, target, "next")
		})
	}
}

// 独立目录和小型标记文件用于区分交换前后两份数据。
func darwinMetadataFixture(t *testing.T, root, name string) string {
	t.Helper()
	d := filepath.Join(root, name)
	if err := os.Mkdir(d, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "version"), []byte(name), 0600); err != nil {
		t.Fatal(err)
	}
	return d
}
func checkDarwinMetadata(t *testing.T, d, want string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(d, "version"))
	if err != nil || string(data) != want {
		t.Fatalf("version=%q want=%q err=%v", data, want, err)
	}
}
