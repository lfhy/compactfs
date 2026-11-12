package fuse

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/files"
)

func TestRemoteLookupUsesOneRPCAndIncludesPendingAttributes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root, _ := metadataFixture(t)
	storage := fixtureStorage(root)
	file, err := storage.CreateFile(ctx, 1, "original", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	if _, err := storage.Link(ctx, file.Inode(), 1, "alias"); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("pending"), 19); err != nil {
		t.Fatal(err)
	}
	want, err := file.Stat(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const clusterID = "lookup-test"
	const nodeID = "meta"
	secret := strings.Repeat("s", 32)
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: clusterID, Incarnation: "fixture",
		Nodes: map[string]cluster.NodeKeys{nodeID: {TokenKey: strings.Repeat("t", 32), SecretKey: secret, ReceiptKey: strings.Repeat("r", 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Uint64
	server, err := files.NewServer(files.ServerConfig{
		FileSystem: storage, Authority: authority, ClusterID: clusterID, NodeID: nodeID,
		Keys: map[string]cluster.Identity{"reader": {Principal: "reader", SecretAccessKey: secret, Roles: []string{"reader"}}},
		Gate: func(context.Context) error { calls.Add(1); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Close(stop); err != nil {
			t.Error(err)
		}
	}()
	client, err := files.Dial(ctx, files.ClientConfig{Server: httpServer.URL, ClusterID: clusterID, NodeID: nodeID, AccessKeyID: "reader", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	}()
	root.FS = client
	before := calls.Load()
	out := gofuse.EntryOut{}
	child, status := root.Lookup(ctx, "alias", &out)
	if status != 0 {
		t.Fatal(status)
	}
	if got := calls.Load() - before; got != 1 {
		t.Fatalf("one FUSE lookup sent %d metadata RPCs", got)
	}
	if out.Ino != file.Inode() || out.Size != uint64(want.Size) || out.Nlink != 2 || out.Mtime != uint64(want.ModTime.Unix()) || out.Mtimensec != uint32(want.ModTime.Nanosecond()) {
		t.Fatalf("lookup lost current attributes: %+v want %+v", out.Attr, want)
	}
	if entry := child.Operations().(*Node).Entry; entry.Parent != 1 || entry.Name != "alias" || entry.Chunks != nil {
		t.Fatalf("lookup lost requested alias: %+v", entry)
	}
	before = calls.Load()
	if _, status := root.Lookup(ctx, "missing", &gofuse.EntryOut{}); status != syscall.ENOENT {
		t.Fatalf("missing lookup: %v", status)
	}
	if got := calls.Load() - before; got != 1 {
		t.Fatalf("negative FUSE lookup sent %d metadata RPCs", got)
	}
}
