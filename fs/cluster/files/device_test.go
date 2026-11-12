package files

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteDevicesAuthorizationAndNamespace(t *testing.T) {
	ctx := context.Background()
	f := newNamespaceFixture(t)
	a, b := f.dial(t, "a1", "scope-a"), f.dial(t, "b", "scope-b")
	reader := f.dial(t, "ar", "scope-a")
	left, err := a.CreateDevice(ctx, 1, "device", meta.KindCharDevice, 0600, 123, 456, 0x103)
	if err != nil {
		t.Fatal(err)
	}
	right, err := b.CreateDevice(ctx, 1, "device", meta.KindBlockDevice, 0640, 1, 2, 0x77b)
	if err != nil || left.Inode != right.Inode {
		t.Fatal(left, right, err)
	}
	got, err := reader.GetAttr(ctx, right.Inode)
	if err != nil || got.Kind != meta.KindCharDevice || got.Rdev != 0x103 || got.UID != 123 || got.GID != 456 {
		t.Fatal("inode crossed namespace", got, err)
	}
	_, err = reader.CreateDevice(ctx, 1, "denied", meta.KindCharDevice, 0600, 0, 0, 0x103)
	requirePermissionDenied(t, err)
	if _, err := a.OpenData(ctx, left.Inode); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	if _, err := a.CreateDevice(ctx, 1, "wrong-kind", meta.KindFile, 0600, 0, 0, 0x103); !errors.Is(err, syscall.EINVAL) {
		t.Fatal(err)
	}
	if !mutation("mknod") || replayableQuery("mknod") {
		t.Fatal("device mutation may be replayed or lacks writer authorization")
	}
}
