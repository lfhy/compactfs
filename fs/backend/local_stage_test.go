package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// 让取消恰好发生在读完最后一块时，不因已经消费输入而发布新文件。
type canceledStageInput struct{ cancel context.CancelFunc }

func (r canceledStageInput) Read(p []byte) (int, error) { r.cancel(); return copy(p, "lost"), io.EOF }

func TestLocalStagePublicationBoundaries(t *testing.T) {
	for _, mode := range []localPublication{localReplace, localImmutable, localNamedImmutable} {
		root := t.TempDir()
		b, err := NewLocal(root)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		const name = "first/second/object"
		if err = b.put(ctx, name, canceledStageInput{cancel}, 4, mode); !errors.Is(err, context.Canceled) {
			t.Fatalf("mode %d canceled: %v", mode, err)
		}
		cancel()
		if err = b.put(t.Context(), name, bytes.NewBufferString("short"), 6, mode); err == nil {
			t.Fatalf("mode %d accepted size mismatch", mode)
		}
		dir := filepath.Join(root, "first", "second")
		if list, err := os.ReadDir(dir); err != nil || len(list) != 0 {
			t.Fatalf("mode %d partial object: %d, %v", mode, len(list), err)
		}
		put := func(data string) error {
			return b.put(t.Context(), name, bytes.NewBufferString(data), int64(len(data)), mode)
		}
		if err = put("first"); err != nil {
			t.Fatal(err)
		}
		err = put("second")
		expected := "first"
		if mode == localReplace {
			if err != nil {
				t.Fatal(err)
			}
			expected = "second"
		} else if !errors.Is(err, ErrExists) {
			t.Fatalf("mode %d replaced winner: %v", mode, err)
		}
		payload, err := os.ReadFile(filepath.Join(root, name))
		if err != nil || string(payload) != expected {
			t.Fatalf("mode %d changed payload: %v", mode, err)
		}
		// 已缓存目录失效也必须恢复同步屏障，且不能残留任何命名暂存。
		if err = os.Remove(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
		if err = os.Remove(dir); err != nil {
			t.Fatal(err)
		}
		if err = put("recreated"); err != nil {
			t.Fatal(err)
		}
		if list, err := os.ReadDir(dir); err != nil || len(list) != 1 || list[0].Name() != "object" {
			t.Fatalf("mode %d extra entry: %d, %v", mode, len(list), err)
		}
	}
}
