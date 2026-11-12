//go:build linux

package fuse

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

func TestMountedXattrs(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for persistent kernel xattrs")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			ctx := context.Background()
			work := t.TempDir()
			options := []option.Option{option.WithMetadata(meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20})}
			root, _ := metadataFixture(t, options...)
			mountpoint := filepath.Join(work, "mnt")
			if err := os.Mkdir(mountpoint, 0700); err != nil {
				t.Fatal(err)
			}
			var server *gofuse.Server
			unmount := func() {
				if server != nil {
					current := server
					server = nil
					if err := current.Unmount(); err != nil {
						t.Error(err)
					}
					current.Wait()
				}
			}
			defer unmount()
			mount := func() {
				var err error
				server, err = Mount(root.FS, mountpoint, Options{})
				if err != nil {
					t.Fatal(err)
				}
			}
			mount()
			path := filepath.Join(mountpoint, "file")
			if err := os.WriteFile(path, nil, 0600); err != nil {
				t.Fatal(err)
			}
			get := func(path, name string) []byte {
				t.Helper()
				size, err := unix.Getxattr(path, name, nil)
				if err != nil {
					t.Fatal(name, err)
				}
				value := make([]byte, size)
				n, err := unix.Getxattr(path, name, value)
				if err != nil || n != size {
					t.Fatalf("get %q: %d/%d %v", name, n, size, err)
				}
				return value
			}
			values := map[string][]byte{"user.empty": {}, "user.binary\xff": {0, 1, 0xff, 0, 2}, "user." + strings.Repeat("n", 250): bytes.Repeat([]byte{0, 0xff, 3, 4}, 16384)}
			for name, value := range values {
				if err := unix.Setxattr(path, name, value, unix.XATTR_CREATE); err != nil {
					t.Fatal(name, err)
				}
				if !bytes.Equal(get(path, name), value) {
					t.Fatalf("xattr %q differs", name)
				}
				if len(value) > 1 {
					if _, err := unix.Getxattr(path, name, make([]byte, len(value)-1)); !errors.Is(err, unix.ERANGE) {
						t.Fatalf("small get %q: %v", name, err)
					}
				}
			}
			if err := os.Link(path, filepath.Join(mountpoint, "alias")); err != nil {
				t.Fatal(err)
			}
			if err := unix.Setxattr(filepath.Join(mountpoint, "alias"), "user.binary\xff", []byte("alias\x00write"), unix.XATTR_REPLACE); err != nil {
				t.Fatal(err)
			}
			values["user.binary\xff"] = []byte("alias\x00write")
			if !bytes.Equal(get(path, "user.binary\xff"), values["user.binary\xff"]) {
				t.Fatal("hardlink xattrs differ")
			}
			listSize, err := unix.Listxattr(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			list := make([]byte, listSize)
			if n, err := unix.Listxattr(path, list); err != nil || n != listSize {
				t.Fatal(n, err)
			}
			for name := range values {
				if !bytes.Contains(list, append([]byte(name), 0)) {
					t.Fatalf("list missing %q: %q", name, list)
				}
			}
			if _, err := unix.Listxattr(path, make([]byte, listSize-1)); !errors.Is(err, unix.ERANGE) {
				t.Fatalf("small list: %v", err)
			}
			entry, err := root.FS.Lookup(ctx, 1, "file")
			if err != nil {
				t.Fatal(err)
			}
			before, err := root.FS.GetAttr(ctx, entry.Inode)
			if err != nil {
				t.Fatal(err)
			}
			for _, test := range []struct {
				name  string
				value []byte
				flags int
				want  error
			}{
				{"user.empty", nil, unix.XATTR_CREATE, unix.EEXIST}, {"user.missing", nil, unix.XATTR_REPLACE, unix.ENODATA},
				{"user.invalid", nil, 3, unix.EINVAL}, {"user.large", make([]byte, 65537), 0, unix.E2BIG},
				{"system.posix_acl_access", []byte("invalid ACL"), 0, unix.EOPNOTSUPP}, {"system.other", nil, 0, unix.EOPNOTSUPP},
			} {
				if err := unix.Setxattr(path, test.name, test.value, test.flags); !errors.Is(err, test.want) {
					t.Fatalf("failed set %q flags=%d: %v want %v", test.name, test.flags, err, test.want)
				}
			}
			if err := unix.Removexattr(path, "user.missing"); !errors.Is(err, unix.ENODATA) {
				t.Fatal(err)
			}
			after, err := root.FS.GetAttr(ctx, entry.Inode)
			if err != nil || !reflect.DeepEqual(before, after) {
				t.Fatalf("failed xattr changed inode: before=%+v after=%+v err=%v", before, after, err)
			}
			if _, err := unix.Getxattr(path, "user.missing", nil); !errors.Is(err, unix.ENODATA) {
				t.Fatal(err)
			}
			if !bytes.Equal(get(path, "user.binary\xff"), values["user.binary\xff"]) {
				t.Fatal("miss/ACL poisoned xattr capability")
			}
			orphanPath := filepath.Join(mountpoint, "orphan")
			file, err := os.OpenFile(orphanPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
			if err != nil {
				t.Fatal(err)
			}
			defer file.Close()
			if err := unix.Fsetxattr(int(file.Fd()), "user.orphan", []byte("before"), 0); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(orphanPath); err != nil {
				t.Fatal(err)
			}
			if err := unix.Fsetxattr(int(file.Fd()), "user.orphan", []byte("after-unlink"), unix.XATTR_REPLACE); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 32)
			if n, err := unix.Fgetxattr(int(file.Fd()), "user.orphan", buf); err != nil || string(buf[:n]) != "after-unlink" {
				t.Fatal(n, err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			if err := root.FS.SyncMetadata(ctx); err != nil {
				t.Fatal(err)
			}
			unmount()
			if err := fixtureStorage(root).Close(); err != nil {
				t.Fatal(err)
			}
			root, _ = metadataFixture(t, options...)
			mount()
			for name, value := range values {
				if !bytes.Equal(get(path, name), value) {
					t.Fatalf("reopened xattr %q differs", name)
				}
			}
			if err := unix.Removexattr(path, "user.empty"); err != nil {
				t.Fatal(err)
			}
			if _, err := unix.Getxattr(path, "user.empty", nil); !errors.Is(err, unix.ENODATA) {
				t.Fatal(err)
			}
			if err := root.FS.SyncMetadata(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMountedXattrPermissions(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" || os.Geteuid() != 0 {
		t.Skip("set COMPACTFS_TEST_FUSE=1 as root for real xattr credentials")
	}
	if _, err := os.Stat("/usr/bin/python3"); err != nil {
		t.Skip("python3 required for isolated credential client")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			ctx := context.Background()
			root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			if _, err := fixtureStorage(root).Namespace().Modify(ctx, 1, func(e *meta.Entry) error { e.Mode = 0777; return nil }); err != nil {
				t.Fatal(err)
			}
			for _, e := range []meta.Entry{{Name: "private", Kind: meta.KindFile, Mode: 0600, UID: 12001, GID: 12002}, {Name: "group", Kind: meta.KindFile, Mode: 0640, UID: 12001, GID: 12003}, {Name: "sticky", Kind: meta.KindDirectory, Mode: 01777}, {Name: "fifo", Kind: meta.KindFIFO, Mode: 0666}} {
				entry, err := root.FS.Create(ctx, 1, e.Name, e.Kind, e.Mode, e.UID, e.GID)
				if err != nil {
					t.Fatal(err)
				}
				if e.Kind == meta.KindFile || e.Kind == meta.KindDirectory {
					for name, value := range map[string]string{"user.test": "user-value", "trusted.secret": "trusted-value", "security.compactfs_test": "security-value"} {
						if err := root.FS.SetXattr(ctx, entry.Inode, name, []byte(value), 0); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if _, err := root.FS.Symlink(ctx, 1, "link", "private", 0, 0); err != nil {
				t.Fatal(err)
			}
			mountpoint, err := os.MkdirTemp("", "cpfs-xattr-permissions-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(mountpoint)
			if err := os.Chmod(mountpoint, 0755); err != nil {
				t.Fatal(err)
			}
			server, err := Mount(root.FS, mountpoint, Options{Mount: gofuse.MountOptions{AllowOther: true}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = server.Unmount(); server.Wait() }()
			run := func(uid, gid uint32, groups []uint32, script string) {
				t.Helper()
				child, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				cmd := exec.CommandContext(child, "/usr/bin/python3", "-c", script, mountpoint)
				cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: gid, Groups: groups}}
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("uid=%d groups=%v: %v\n%s", uid, groups, err, output)
				}
			}
			const prelude = `import os, sys, errno
p = os.fsencode(sys.argv[1])
def fails(want, fn):
    try: fn()
    except OSError as error: assert error.errno == want, (error.errno, want)
    else: raise AssertionError('unexpected success')
`
			run(12001, 12002, nil, prelude+`
f = p+b'/private'
os.setxattr(f,b'user.owner',b'created',os.XATTR_CREATE)
assert os.getxattr(f,b'user.owner') == b'created'
assert b'trusted.secret' not in [os.fsencode(n) for n in os.listxattr(f)]
fails(errno.ENODATA,lambda: os.getxattr(f,b'trusted.secret'))
fails(errno.EPERM,lambda: os.setxattr(f,b'trusted.secret',b'bad'))
fails(errno.EPERM,lambda: os.removexattr(f,b'trusted.secret'))
fails(errno.EPERM,lambda: os.setxattr(f,b'security.compactfs_test',b'bad'))
fails(errno.EPERM,lambda: os.removexattr(f,b'security.compactfs_test'))
fails(errno.EPERM,lambda: os.setxattr(p+b'/sticky',b'user.test',b'bad'))
for f in (p+b'/link',p+b'/fifo'):
    fails(errno.ENODATA,lambda: os.getxattr(f,b'user.test',follow_symlinks=False))
    fails(errno.EPERM,lambda: os.setxattr(f,b'user.test',b'bad',follow_symlinks=False))
`)
			run(12004, 12005, []uint32{12003}, prelude+`
assert os.getxattr(p+b'/group',b'user.test') == b'user-value'
fails(errno.EACCES,lambda: os.setxattr(p+b'/group',b'user.test',b'bad'))
fails(errno.EACCES,lambda: os.getxattr(p+b'/private',b'user.test'))
# listxattr has no ordinary file read-permission gate.
assert b'user.test' in [os.fsencode(n) for n in os.listxattr(p+b'/private')]
assert b'trusted.secret' not in [os.fsencode(n) for n in os.listxattr(p+b'/private')]
# The kernel LSM owns security.* get policy, distinct from user.* DAC.
assert os.getxattr(p+b'/private',b'security.compactfs_test') == b'security-value'
`)
			if canListTrustedXattrs(ctx) {
				names := make([]byte, 512)
				if n, err := unix.Listxattr(filepath.Join(mountpoint, "private"), names); err != nil || !bytes.Contains(names[:n], []byte("trusted.secret\x00")) {
					t.Fatalf("privileged trusted list n=%d: %v", n, err)
				}
				// Drop only this child process's effective CAP_SYS_ADMIN. UID0 alone
				// must not reveal trusted names; the daemon/host retain their capabilities.
				run(0, 0, nil, prelude+`
import ctypes
class Header(ctypes.Structure): _fields_=[('version',ctypes.c_uint32),('pid',ctypes.c_int)]
class Data(ctypes.Structure): _fields_=[('effective',ctypes.c_uint32),('permitted',ctypes.c_uint32),('inheritable',ctypes.c_uint32)]
libc=ctypes.CDLL(None,use_errno=True);h=Header(0x20080522,0);d=(Data*2)()
assert libc.capget(ctypes.byref(h),d)==0
d[0].effective &= ~(1<<21)
assert libc.capset(ctypes.byref(h),d)==0
f=p+b'/private'
assert b'trusted.secret' not in [os.fsencode(n) for n in os.listxattr(f)]
fails(errno.ENODATA,lambda: os.getxattr(f,b'trusted.secret'))
fails(errno.EPERM,lambda: os.setxattr(f,b'trusted.secret',b'bad'))
`)
			}
		})
	}
}

func TestMountedCapabilityXattrUnsupported(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" || os.Geteuid() != 0 {
		t.Skip("set COMPACTFS_TEST_FUSE=1 as root for capability policy")
	}
	if _, err := os.Stat("/usr/bin/python3"); err != nil {
		t.Skip("python3 required for isolated credential client")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, mode := range []string{"cached", "direct", "remote"} {
			t.Run(fmt.Sprintf("%s/%s", engine, mode), func(t *testing.T) {
				ctx := context.Background()
				root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
				entry, err := root.FS.Create(ctx, 1, "cap-file", meta.KindFile, 0666, 12001, 12002)
				if err != nil {
					t.Fatal(err)
				}
				mountpoint, err := os.MkdirTemp("", "cpfs-xattr-capability-")
				if err != nil {
					t.Fatal(err)
				}
				defer os.RemoveAll(mountpoint)
				if err := os.Chmod(mountpoint, 0755); err != nil {
					t.Fatal(err)
				}
				storage := root.FS
				if mode == "remote" {
					storage = remoteAccess{Access: storage}
				}
				server, err := Mount(storage, mountpoint, Options{DirectIO: mode == "direct", Mount: gofuse.MountOptions{AllowOther: true}})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = server.Unmount(); server.Wait() }()
				path := filepath.Join(mountpoint, "cap-file")
				caps := make([]byte, 20)
				binary.LittleEndian.PutUint32(caps, 0x02000001)
				binary.LittleEndian.PutUint32(caps[4:], 1<<unix.CAP_NET_BIND_SERVICE)
				before, err := root.FS.GetAttr(ctx, entry.Inode)
				if err != nil {
					t.Fatal(err)
				}
				if err := unix.Setxattr(path, "security.capability", caps, 0); !errors.Is(err, unix.EOPNOTSUPP) {
					t.Fatal("set capability must be explicitly unsupported", err)
				}
				after, err := root.FS.GetAttr(ctx, entry.Inode)
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Fatal("rejected capability changed inode", before, after, err)
				}
				missing := func() {
					t.Helper()
					if _, err := unix.Getxattr(path, "security.capability", nil); !errors.Is(err, unix.ENODATA) {
						t.Fatal("capability exposed", err)
					}
				}
				missing()
				child, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				cmd := exec.CommandContext(child, "/usr/bin/python3", "-c", "import os,sys; f=os.open(sys.argv[1],os.O_WRONLY); assert os.write(f,b'x')==1; os.fsync(f); os.close(f)", path)
				cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 12001, Gid: 12002}}
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("ordinary write: %v\n%s", err, out)
				}
				missing()
				if err := unix.Setxattr(path, "security.compactfs_test", []byte("ordinary-security"), 0); err != nil {
					t.Fatal(err)
				}
				value := make([]byte, 64)
				if n, err := unix.Getxattr(path, "security.compactfs_test", value); err != nil || string(value[:n]) != "ordinary-security" {
					t.Fatal(n, err)
				}
				// Simulate trusted offline/legacy metadata containing capability bytes.
				// They stay hidden, while an explicit privileged remove may clean them.
				if err := fixtureStorage(root).Namespace().SetXattr(ctx, entry.Inode, "security.capability", caps, 0); err != nil {
					t.Fatal(err)
				}
				missing()
				names := make([]byte, 512)
				if n, err := unix.Listxattr(path, names); err != nil || bytes.Contains(names[:n], []byte("security.capability\x00")) {
					t.Fatalf("capability listed: n=%d err=%v", n, err)
				}
				if err := unix.Removexattr(path, "security.capability"); err != nil {
					t.Fatal("explicit capability cleanup", err)
				}
				if _, err := fixtureStorage(root).Namespace().GetXattr(ctx, entry.Inode, "security.capability"); !errors.Is(err, unix.ENODATA) {
					t.Fatal("raw capability not removed", err)
				}
			})
		}
	}
}
