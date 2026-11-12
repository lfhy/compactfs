package files

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteOpenReplacementAndDirectoryReferenceSession(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 4096)
	client, peer, reader := fixture.dial("writer", nil), fixture.dial("writer", nil), fixture.dial("reader", nil)
	ctx := context.Background()
	target, err := client.CreateData(ctx, 1, "target", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.WriteAt(ctx, []byte("old"), 0); err != nil {
		t.Fatal(err)
	}
	source, err := peer.Create(ctx, 1, "source", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.RenameEntry(ctx, 1, "source", 1, "target"); err != nil {
		t.Fatal(err)
	}
	if info, err := target.Stat(ctx); err != nil || info.Nlink != 0 {
		t.Fatalf("old target fstat: %+v %v", info, err)
	}
	if _, err := target.WriteAt(ctx, []byte("FD"), 1); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 3)
	if _, err := target.ReadAt(ctx, got, 0); err != nil || string(got) != "oFD" {
		t.Fatalf("old target data: %q %v", got, err)
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if e, err := peer.Lookup(ctx, 1, "target"); err != nil || e.Inode != source.Inode {
		t.Fatalf("new target lost: %+v %v", e, err)
	}
	dir, err := client.Create(ctx, 1, "dir", meta.KindDirectory, 0750, 11, 12)
	if err != nil {
		t.Fatal(err)
	}
	reference, err := reader.RetainInode(ctx, dir.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peer.call(ctx, "inode.release", request{Handle: reference.(*inodeReference).id}); !errors.Is(err, syscall.EBADF) {
		t.Fatalf("foreign session released inode: %v", err)
	}
	if err := client.Unlink(ctx, 1, "dir", meta.UnlinkAny); err != nil {
		t.Fatal(err)
	}
	if info, err := reader.GetAttr(ctx, dir.Inode); err != nil || info.Nlink != 0 || info.UID != 11 {
		t.Fatalf("detached dir metadata: %+v %v", info, err)
	}
	// Lost-client/session cleanup releases references even without inode.release.
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetAttr(ctx, dir.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("session close retained directory: %v", err)
	}
	fixture.server.mu.Lock()
	remaining := len(fixture.server.references)
	fixture.server.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("session references leaked: %d", remaining)
	}
}
