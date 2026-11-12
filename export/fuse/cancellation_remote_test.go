package fuse

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// Inject a persistent background failure at the core.Access boundary, so the
// real files RPC errno encoding and authenticated data transfer are exercised.
type canceledServerAccess struct{ core.Access }

func (a canceledServerAccess) SetAttr(context.Context, uint64, core.AttrUpdate) (meta.Entry, error) {
	return meta.Entry{}, context.Canceled
}
func (a canceledServerAccess) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	f, err := a.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	return canceledServerFile{DataFile: f}, nil
}

type canceledServerFile struct{ core.DataFile }

func (canceledServerFile) SetAttr(context.Context, core.AttrUpdate) (meta.Entry, error) {
	return meta.Entry{}, context.Canceled
}

func (canceledServerFile) WriteAt(context.Context, []byte, int64) (int, error) {
	return 0, context.Canceled
}

func TestRemoteCallbacksDoNotReplayServerCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	root, _ := metadataFixture(t)
	storage := fixtureStorage(root)
	file, err := storage.CreateFile(ctx, 1, "wire-cancel", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	entry, err := file.Stat(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const clusterID, nodeID = "cancel-test", "meta"
	secret := strings.Repeat("s", 32)
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: clusterID, Incarnation: "fixture",
		Nodes: map[string]cluster.NodeKeys{nodeID: {TokenKey: strings.Repeat("t", 32), SecretKey: secret, ReceiptKey: strings.Repeat("r", 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := files.NewServer(files.ServerConfig{
		FileSystem: canceledServerAccess{Access: storage}, Authority: authority, ClusterID: clusterID, NodeID: nodeID,
		Keys: map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(server)
	defer httpServer.Close()
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Close(stop); err != nil {
			t.Error(err)
		}
	}()
	client, err := files.Dial(ctx, files.ClientConfig{Server: httpServer.URL, ClusterID: clusterID, NodeID: nodeID, AccessKeyID: "writer", SecretAccessKey: secret})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	}()
	remote, err := client.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	mode := uint32(0o644)
	_, metaErr := client.SetAttr(ctx, file.Inode(), core.AttrUpdate{Mode: &mode})
	_, writeErr := remote.WriteAt(ctx, []byte("rejected"), 0)
	for _, err := range []error{metaErr, writeErr} {
		if !errors.Is(err, syscall.EINTR) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
			t.Fatalf("wire did not reduce background cancellation to errno-only EINTR: %v ctx=%v", err, ctx.Err())
		}
	}
	node := &Node{FS: client, Entry: entry}
	handle := newHandle(remote)
	attrs := &gofuse.SetAttrIn{SetAttrInCommon: gofuse.SetAttrInCommon{Valid: gofuse.FATTR_MODE, Mode: mode}}
	if status := node.Setattr(ctx, nil, attrs, &gofuse.AttrOut{}); status != syscall.EIO {
		t.Errorf("healthy remote setattr: %v", status)
	}
	if _, status := handle.Write(ctx, []byte("rejected"), 0); status != syscall.EIO {
		t.Errorf("healthy remote write: %v", status)
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if status := node.Setattr(cancelled, nil, attrs, &gofuse.AttrOut{}); status != syscall.EINTR {
		t.Errorf("canceled remote setattr: %v", status)
	}
	if _, status := handle.Write(cancelled, []byte("rejected"), 0); status != syscall.EINTR {
		t.Errorf("canceled remote write: %v", status)
	}
}
