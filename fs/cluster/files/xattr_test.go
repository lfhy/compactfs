package files

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteXattrBytesAuthorizationAndMissingValues(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 4096)
	writer, reader := f.dial("writer", nil), f.dial("reader", nil)
	ctx := context.Background()
	e, err := writer.Create(ctx, 1, "attrs", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	name, value := "user.raw/\xff\xfe", bytes.Repeat([]byte{0, 1, 255, 254}, 16384)
	if err := writer.SetXattr(ctx, e.Inode, name, value, 1); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.GetXattr(ctx, e.Inode, name); err != nil || !bytes.Equal(got, value) {
		t.Fatal("raw attribute wire bytes", len(got), err)
	}
	if names, err := reader.ListXattr(ctx, e.Inode); err != nil || string(names) != name+"\x00" {
		t.Fatal("raw name list", names, err)
	}
	if err := writer.SetXattr(ctx, e.Inode, "user.empty", nil, 0); err != nil {
		t.Fatal(err)
	}
	if got, err := reader.GetXattr(ctx, e.Inode, "user.empty"); err != nil || len(got) != 0 {
		t.Fatal("empty value became missing", got, err)
	}
	if err := writer.SetXattr(ctx, e.Inode, name, nil, 1); !errors.Is(err, syscall.EEXIST) {
		t.Fatal(err)
	}
	if err := writer.SetXattr(ctx, e.Inode, "user.missing", nil, 2); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	requirePermissionDenied(t, reader.SetXattr(ctx, e.Inode, name, []byte("forbidden"), 0))
	requirePermissionDenied(t, reader.RemoveXattr(ctx, e.Inode, name))
	if err := writer.RemoveXattr(ctx, e.Inode, name); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetXattr(ctx, e.Inode, name); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	if err := writer.RemoveXattr(ctx, e.Inode, name); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	for _, method := range []string{"getxattr", "listxattr"} {
		if !replayableQuery(method) || mutation(method) {
			t.Fatal("query classified as mutation", method)
		}
	}
	for _, method := range []string{"setxattr", "removexattr"} {
		if replayableQuery(method) || !mutation(method) {
			t.Fatal("mutation may replay", method)
		}
	}
}

func TestRemoteXattrUsesAuthenticatedNamespace(t *testing.T) {
	f := newNamespaceFixture(t)
	a, b := f.dial(t, "a1", "scope-a"), f.dial(t, "b", "scope-b")
	ctx := context.Background()
	ea, err := a.Create(ctx, 1, "attrs", meta.KindFile, 0600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	eb, err := b.Create(ctx, 1, "attrs", meta.KindFile, 0600, 0, 0)
	if err != nil || ea.Inode != eb.Inode {
		t.Fatal("fixture inode overlap", ea, eb, err)
	}
	for _, row := range []struct {
		c *Client
		v string
	}{{a, "tenant-a"}, {b, "tenant-b"}} {
		if err := row.c.SetXattr(ctx, ea.Inode, "user.tenant", []byte(row.v), 0); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := a.GetXattr(ctx, eb.Inode, "user.tenant"); err != nil || string(got) != "tenant-a" {
		t.Fatal("inode number crossed namespace", got, err)
	}
	if err := b.RemoveXattr(ctx, eb.Inode, "user.tenant"); err != nil {
		t.Fatal(err)
	}
	if got, err := a.GetXattr(ctx, ea.Inode, "user.tenant"); err != nil || string(got) != "tenant-a" {
		t.Fatal("other tenant removed attribute", got, err)
	}
}

func TestDirectLeaseBlocksXattrMutation(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "attrs", 0)
	if err != nil {
		t.Fatal(err)
	}
	file := data.(*File)
	if err := f.client.SetXattr(ctx, file.Inode(), "user.kept", []byte("value"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.call(ctx, "direct.begin", request{Offset: 0, Size: 4}); err != nil {
		t.Fatal(err)
	}
	if err := f.peer.SetXattr(ctx, file.Inode(), "user.bad", []byte("bad"), 0); !errors.Is(err, syscall.EAGAIN) {
		t.Fatal("xattr escaped write lease", err)
	}
	if err := f.peer.RemoveXattr(ctx, file.Inode(), "user.kept"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatal("remove escaped write lease", err)
	}
	if got, err := f.peer.GetXattr(ctx, file.Inode(), "user.kept"); err != nil || string(got) != "value" {
		t.Fatal(got, err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
