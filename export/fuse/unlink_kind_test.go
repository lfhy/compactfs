package fuse

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/meta"
)

// This crosses the production authenticated HTTP/WebSocket transport. Gate
// counts independent RPCs, including rejected unlink requests; server-local
// Lookup used for lease/close admission is deliberately not a second RPC.
func TestRemoteTypedUnlinkUsesOneRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	root, raw := metadataFixture(t)
	storage := fixtureStorage(root)
	const clusterID = "typed-unlink"
	const secret = "0123456789abcdef0123456789abcdef"
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: clusterID, Incarnation: "fixture",
		Nodes: map[string]cluster.NodeKeys{"meta": {TokenKey: strings.Repeat("t", 32), SecretKey: secret, ReceiptKey: strings.Repeat("r", 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Uint64
	server, err := files.NewServer(files.ServerConfig{
		FileSystem: storage, Authority: authority, ClusterID: clusterID, NodeID: "meta",
		Keys: map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}}},
		Gate: func(context.Context) error { calls.Add(1); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	t.Cleanup(func() {
		stop, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		if err := server.Close(stop); err != nil {
			t.Error(err)
		}
	})
	client, err := files.Dial(ctx, files.ClientConfig{Server: httpServer.URL, ClusterID: clusterID, NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	root.FS = client
	create := func(name string, kind meta.Kind) meta.Entry {
		t.Helper()
		e, err := storage.Create(ctx, 1, name, kind, 0o700, 11, 12)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	create("file", meta.KindFile)
	create("empty", meta.KindDirectory)
	full := create("full", meta.KindDirectory)
	if _, err := storage.Create(ctx, full.Inode, "child", meta.KindFile, 0o600, 11, 12); err != nil {
		t.Fatal(err)
	}
	beforeInvalid := calls.Load()
	if err := client.Unlink(ctx, 1, "file", meta.UnlinkKind(255)); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("invalid client selector: %v", err)
	}
	if calls.Load() != beforeInvalid {
		t.Fatal("invalid client selector sent an RPC")
	}
	for _, row := range []struct {
		name  string
		rmdir bool
		want  syscall.Errno
	}{
		{"empty", false, syscall.EISDIR},
		{"file", true, syscall.ENOTDIR},
		{"full", true, syscall.ENOTEMPTY},
		{"missing", false, syscall.ENOENT},
		{"missing", true, syscall.ENOENT},
		{"file", false, 0},
		{"empty", true, 0},
	} {
		t.Run(row.name+"/"+map[bool]string{true: "rmdir", false: "unlink"}[row.rmdir]+"/"+row.want.Error(), func(t *testing.T) {
			parent, err := storage.GetAttr(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			entry, lookupErr := storage.Lookup(ctx, 1, row.name)
			if lookupErr == nil {
				var out gofuse.EntryOut
				if status := raw.Lookup(nil, &gofuse.InHeader{NodeId: 1}, row.name, &out); !status.Ok() {
					t.Fatal(status)
				}
				defer raw.Forget(out.NodeId, 1)
			}
			cached := root.GetChild(row.name)
			before := calls.Load()
			var status syscall.Errno
			if row.rmdir {
				status = syscall.Errno(raw.Rmdir(nil, &gofuse.InHeader{NodeId: 1}, row.name))
			} else {
				status = syscall.Errno(raw.Unlink(nil, &gofuse.InHeader{NodeId: 1}, row.name))
			}
			if status != row.want {
				t.Fatalf("status=%v want=%v", status, row.want)
			}
			if got := calls.Load() - before; got != 1 {
				t.Fatalf("one FUSE operation sent %d RPCs, want one typed unlink", got)
			}
			if status == 0 {
				if _, err := storage.Lookup(ctx, 1, row.name); !errors.Is(err, meta.ErrNotFound) {
					t.Fatalf("successful delete retained name: %v", err)
				}
				if root.GetChild(row.name) != nil {
					t.Fatal("successful delete retained adapter child")
				}
				return
			}
			if got, err := storage.GetAttr(ctx, 1); err != nil || !reflect.DeepEqual(got, parent) {
				t.Fatalf("rejected operation changed parent: got=%+v want=%+v err=%v", got, parent, err)
			}
			if lookupErr == nil {
				got, err := storage.Lookup(ctx, 1, row.name)
				if err != nil || !reflect.DeepEqual(got, entry) || root.GetChild(row.name) != cached {
					t.Fatalf("rejected operation changed existing dentry: %+v %v", got, err)
				}
			}
		})
	}
	// Every non-directory kind is legal for unlink, without allocating data
	// handles or asking the remote client to preflight its type with Lookup.
	for _, kind := range []meta.Kind{meta.KindSocket, meta.KindFIFO, meta.KindSymlink, meta.KindCharDevice, meta.KindBlockDevice} {
		t.Run("special/"+fmt.Sprint(kind), func(t *testing.T) {
			name := "special"
			var entry meta.Entry
			var err error
			switch kind {
			case meta.KindSymlink:
				entry, err = storage.Symlink(ctx, 1, name, "unresolved-target", 11, 12)
			case meta.KindCharDevice, meta.KindBlockDevice:
				entry, err = storage.CreateDevice(ctx, 1, name, kind, 0o600, 11, 12, 0x123)
			default:
				entry = create(name, kind)
			}
			if err != nil {
				t.Fatal(err)
			}
			before := calls.Load()
			if status := raw.Rmdir(nil, &gofuse.InHeader{NodeId: 1}, name); status != gofuse.Status(syscall.ENOTDIR) {
				t.Fatalf("rmdir(%v)=%v", kind, status)
			}
			if got := calls.Load() - before; got != 1 {
				t.Fatalf("wrong-type special delete sent %d RPCs", got)
			}
			if got, err := storage.Lookup(ctx, 1, name); err != nil || got.Inode != entry.Inode {
				t.Fatal("wrong-type delete lost special inode", got, err)
			}
			before = calls.Load()
			if status := raw.Unlink(nil, &gofuse.InHeader{NodeId: 1}, name); !status.Ok() {
				t.Fatal(status)
			}
			if got := calls.Load() - before; got != 1 {
				t.Fatalf("special unlink sent %d RPCs", got)
			}
			if _, err := storage.GetAttr(ctx, entry.Inode); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("special inode retained after unlink: %v", err)
			}
		})
	}
}
