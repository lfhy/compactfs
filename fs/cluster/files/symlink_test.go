package files

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteSymlinkPreservesBytesAndReaderAuthorization(t *testing.T) {
	ctx := context.Background()
	f := newIntegrationFixture(t, t.TempDir(), false, 1024)
	writer, reader := f.dial("writer", nil), f.dial("reader", nil)
	target := "../raw/\xff\xfe"
	link, err := writer.Symlink(ctx, 1, "link", target, 123, 456)
	if err != nil || link.Kind != meta.KindSymlink || link.Size != int64(len(target)) || link.UID != 123 || link.GID != 456 {
		t.Fatal(link, err)
	}
	if got, err := reader.Readlink(ctx, link.Inode); err != nil || got != target {
		t.Fatal("JSON changed target bytes", got, err)
	}
	_, err = reader.Symlink(ctx, 1, "forbidden", "target", 0, 0)
	requirePermissionDenied(t, err)
	if _, err := reader.OpenData(ctx, link.Inode); !errors.Is(err, syscall.ELOOP) {
		t.Fatal(err)
	}
	if _, err := writer.Readlink(ctx, 1); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	if !replayableQuery("readlink") || replayableQuery("symlink") || !mutation("symlink") {
		t.Fatal("symlink RPC classified incorrectly")
	}
}

func TestRemoteSymlinkPathResolutionCannotCrossNamespace(t *testing.T) {
	ctx := context.Background()
	f := newNamespaceFixture(t)
	a, b := f.dial(t, "a1", "scope-a"), f.dial(t, "b", "scope-b")
	reader := f.dial(t, "ar", "scope-a")
	linkA, err := a.Symlink(ctx, 1, "link", "/target-a", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	linkB, err := b.Symlink(ctx, 1, "link", "/target-b", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if linkA.Inode != linkB.Inode {
		t.Fatal("fixture did not reuse the same local inode across namespaces")
	}
	if target, err := reader.Readlink(ctx, linkB.Inode); err != nil || target != "/target-a" {
		t.Fatal("numeric inode escaped authenticated namespace", target, err)
	}
	entryA, err := a.Create(ctx, 1, "target-a", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Create(ctx, 1, "target-b", meta.KindFile, 0600, 0, 0); err != nil {
		t.Fatal(err)
	}
	resolved, err := core.ResolvePath(ctx, reader, "link", core.PathOptions{FollowFinal: true})
	if err != nil || resolved.Entry.Inode != entryA.Inode {
		t.Fatal(resolved, err)
	}
	if _, err := core.ResolvePath(ctx, reader, "/target-b", core.PathOptions{FollowFinal: true}); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("path lookup crossed namespace", err)
	}
	_, err = reader.Symlink(ctx, 1, "forbidden", "/target-b", 0, 0)
	requirePermissionDenied(t, err)
}
