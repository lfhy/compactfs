package fuse

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/core"
)

type appendProbe struct {
	core.DataFile
	body string
	err  error
}

func (p *appendProbe) Append(_ context.Context, data []byte) (int64, int, error) {
	p.body += string(data)
	if p.err != nil {
		return 0, 0, p.err
	}
	return 42, len(data), nil
}

func TestAppendFlagsAndUnknownOutcome(t *testing.T) {
	p := new(appendProbe)
	h := &Handle{file: p, remote: true}
	parts := [][]byte{[]byte("ab"), []byte("cd")}
	if _, _, handled := h.TryWriteWithFlags(t.Context(), parts, 7, syscall.O_WRONLY); handled || p.body != "" {
		t.Fatal("handled a positional write")
	}
	if n, status, handled := h.TryWriteWithFlags(t.Context(), parts, 7, syscall.O_APPEND); n != 4 || status != 0 || !handled || p.body != "abcd" {
		t.Fatalf("vectored append: n=%d status=%v handled=%v body=%q", n, status, handled, p.body)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p.err = errors.Join(core.ErrAppendOutcomeUnknown, context.Canceled)
	if n, status, handled := h.TryWriteWithFlags(ctx, parts, 7, syscall.O_APPEND); n != 0 || status != syscall.EIO || !handled {
		t.Fatalf("unknown commit: n=%d status=%v handled=%v", n, status, handled)
	}
}
