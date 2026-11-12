package fuse

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestXattrNamespacesAndTypeRestrictions(t *testing.T) {
	for _, kind := range []meta.Kind{meta.KindFile, meta.KindDirectory, meta.KindSymlink, meta.KindFIFO, meta.KindSocket, meta.KindCharDevice, meta.KindBlockDevice} {
		n := &Node{Entry: meta.Entry{Kind: kind}}
		for _, name := range []string{"user.value", "user.\xff/slash", "trusted.value", "security.value"} {
			read, write := n.xattrNamespace(name, false), n.xattrNamespace(name, true)
			if strings.HasPrefix(name, "user.") && kind != meta.KindFile && kind != meta.KindDirectory {
				if read != syscall.ENODATA || write != syscall.EPERM {
					t.Fatalf("kind=%v: read=%v write=%v", kind, read, write)
				}
			} else if read != 0 || write != 0 {
				t.Fatalf("kind=%v name=%q: read=%v write=%v", kind, name, read, write)
			}
		}
		for _, test := range []struct {
			name string
			want syscall.Errno
		}{
			{"", syscall.EINVAL}, {"user.\x00a", syscall.EINVAL}, {"user.", syscall.EINVAL},
			{"trusted.", syscall.EINVAL}, {"security.", syscall.EINVAL},
			{"user." + strings.Repeat("x", 251), syscall.ERANGE},
			{"system.posix_acl_access", syscall.EOPNOTSUPP}, {"system.posix_acl_default", syscall.EOPNOTSUPP}, {"other.a", syscall.EOPNOTSUPP},
		} {
			if got := n.xattrNamespace(test.name, true); got != test.want {
				t.Fatalf("kind=%v name=%q: %v want %v", kind, test.name, got, test.want)
			}
		}
	}
}

type listXattrAccess struct {
	core.Access
	names []byte
	err   error
}

func (a listXattrAccess) ListXattr(context.Context, uint64) ([]byte, error) { return a.names, a.err }

func TestXattrSizeProbeAndFilteredList(t *testing.T) {
	ctx := &gofuse.Context{Caller: gofuse.Caller{Pid: ^uint32(0)}} // cannot carry effective host capabilities
	names := []byte("security.test\x00security.capability\x00system.posix_acl_access\x00trusted.hidden\x00user.\xff\x00")
	want := []byte("security.test\x00user.\xff\x00")
	n := &Node{FS: listXattrAccess{names: names}, Entry: meta.Entry{Inode: 42, Kind: meta.KindFile}}
	if size, errno := n.Listxattr(ctx, nil); errno != 0 || int(size) != len(want) {
		t.Fatal(size, errno)
	}
	dest := bytes.Repeat([]byte{0x7f}, len(want)-1)
	before := append([]byte(nil), dest...)
	if size, errno := n.Listxattr(ctx, dest); errno != syscall.ERANGE || size != 0 || !bytes.Equal(dest, before) {
		t.Fatal(size, errno, dest)
	}
	dest = make([]byte, len(want)+5)
	if size, errno := n.Listxattr(ctx, dest); errno != 0 || int(size) != len(want) || !bytes.Equal(dest[:size], want) {
		t.Fatal(size, errno, dest)
	}
	if string(names) != "security.test\x00security.capability\x00system.posix_acl_access\x00trusted.hidden\x00user.\xff\x00" {
		t.Fatal("mutated borrowed name bytes")
	}
	n.FS = listXattrAccess{names: []byte("user.unterminated")}
	if _, errno := n.Listxattr(ctx, nil); errno != syscall.EIO {
		t.Fatal(errno)
	}
	n.FS = listXattrAccess{err: syscall.EIO}
	if _, errno := n.Listxattr(ctx, nil); errno != syscall.EIO {
		t.Fatal(errno)
	}
	for _, value := range [][]byte{nil, {}, []byte{0, 0xff, 0, 1}} {
		if size, errno := xattrReply(value, nil); errno != 0 || int(size) != len(value) {
			t.Fatal(size, errno)
		}
		if len(value) > 1 {
			dest := bytes.Repeat([]byte{7}, len(value)-1)
			before := append([]byte(nil), dest...)
			if _, errno := xattrReply(value, dest); errno != syscall.ERANGE || !reflect.DeepEqual(dest, before) {
				t.Fatal(errno, dest)
			}
		}
	}
}

func TestCapabilityXattrDoesNotExposeExecutablePrivileges(t *testing.T) {
	n := &Node{FS: capabilityXattrAccess{}, Entry: meta.Entry{Kind: meta.KindFile}}
	if _, errno := n.Getxattr(context.Background(), "security.capability", nil); errno != syscall.ENODATA {
		t.Fatal(errno)
	}
	if errno := n.Setxattr(context.Background(), "security.capability", []byte("capability"), 0); errno != syscall.EOPNOTSUPP {
		t.Fatal(errno)
	}
	n.FS = failedXattrAccess{err: syscall.ENOENT}
	if _, errno := n.Getxattr(context.Background(), "security.capability", nil); errno != syscall.ENOENT {
		t.Fatal("lost inode existence check", errno)
	}
}

type capabilityXattrAccess struct{ core.Access }

func (capabilityXattrAccess) GetXattr(context.Context, uint64, string) ([]byte, error) {
	return []byte("untrusted capability bytes"), nil
}

type failedXattrAccess struct {
	core.Access
	err error
}

func (a failedXattrAccess) GetXattr(context.Context, uint64, string) ([]byte, error) {
	return nil, a.err
}
func (a failedXattrAccess) SetXattr(context.Context, uint64, string, []byte, uint32) error {
	return a.err
}
func (a failedXattrAccess) RemoveXattr(context.Context, uint64, string) error { return a.err }

func TestXattrFailureUsesRequestCancellation(t *testing.T) {
	n := &Node{FS: failedXattrAccess{err: context.Canceled}, Entry: meta.Entry{Kind: meta.KindFile}}
	for _, cancelled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		want := syscall.EIO
		if cancelled {
			cancel()
			want = syscall.EINTR
		}
		if _, errno := n.Getxattr(ctx, "user.a", nil); !errors.Is(errno, want) {
			t.Fatal(cancelled, errno)
		}
		if errno := n.Setxattr(ctx, "user.a", nil, 0); !errors.Is(errno, want) {
			t.Fatal(cancelled, errno)
		}
		if errno := n.Removexattr(ctx, "user.a"); !errors.Is(errno, want) {
			t.Fatal(cancelled, errno)
		}
	}
}
