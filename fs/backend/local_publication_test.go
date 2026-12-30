package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"
)

// 第一个写入还在创建临时文件时，第二个写入可先完成发布。先行失败不影响已确认的对象。
func TestLocalConcurrentFirstPublish(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	dir := t.TempDir()
	b, err := NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	key := "chunks/xxh3-128/ab/cd/immutable"
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	finished := make(chan error, 1)
	go func() { finished <- b.PutImmutable(ctx, key, r, 32) }()
	if _, err = w.Write([]byte("pending")); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("premature object: %v", err)
	}
	entries, err := b.List(ctx, "chunks/")
	if err != nil || len(entries) != 0 {
		t.Fatalf("premature entry: %d %v", len(entries), err)
	}
	payload := bytes.Repeat([]byte{137}, 32)
	if err = b.PutImmutable(ctx, key, bytes.NewReader(payload), 32); err != nil {
		t.Fatal(err)
	}
	if err = w.CloseWithError(io.ErrUnexpectedEOF); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-finished:
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("partial publication error: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other, err := NewLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := other.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(opened)
	if err = errors.Join(readErr, opened.Close()); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("winning bytes=%d, err=%v", len(got), err)
	}
	trash, err := filepath.Glob(filepath.Join(dir, filepath.Dir(key), ".compactfs-put-*"))
	if err != nil || len(trash) != 0 {
		t.Fatalf("temporary files %d %v", len(trash), err)
	}
}
