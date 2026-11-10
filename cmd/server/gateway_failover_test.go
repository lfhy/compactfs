package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestGatewayClientReauthenticatesToNewLeaderWithoutReplayingMutation(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	volume := clusterfs.VolumeInfo{Version: clusterfs.Version, VolumeID: "same-volume", Format: format, Encoder: "raw", MaxIO: clusterfs.DefaultMaxIO}
	var leader [2]atomic.Bool
	var creates [2]atomic.Int64
	var authentications [2]atomic.Int64
	newMeta := func(index int) *httptest.Server {
		rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: "meta", Authenticate: func(ak, _ string) (cluster.Identity, error) {
			if ak != "writer" {
				return cluster.Identity{}, errors.New("unknown account")
			}
			authentications[index].Add(1)
			return cluster.Identity{Principal: "writer", SecretAccessKey: secret, Roles: []string{"client"}}, nil
		}, Handler: func(_ context.Context, _ cluster.Principal, method string, _ json.RawMessage) (any, error) {
			if !leader[index].Load() {
				return nil, cluster.Error(cluster.CodeUnavailable, "not quorum leader")
			}
			switch method {
			case "volume":
				return map[string]any{"volume": volume}, nil
			case "getattr":
				return map[string]any{"entry": meta.Entry{Inode: 1, Name: "new-leader"}}, nil
			case "open":
				return map[string]any{"handle": "session-owned-handle", "entry": meta.Entry{Inode: 1}}, nil
			case "create":
				creates[index].Add(1)
				return map[string]any{"entry": meta.Entry{Inode: 2}}, nil
			default:
				return map[string]any{}, nil
			}
		}})
		if err != nil {
			t.Fatal(err)
		}
		httpServer := httptest.NewServer(rpc)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = rpc.Close(ctx)
			httpServer.Close()
		})
		return httpServer
	}
	a, b := newMeta(0), newMeta(1)
	leader[0].Store(true)
	gwHTTP := httptest.NewUnstartedServer(nil)
	gw, err := clustergateway.New(clustergateway.Config{Advertise: "http://" + gwHTTP.Listener.Addr().String()})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	gwHTTP.Config.Handler = gw
	gwHTTP.Start()
	defer gwHTTP.Close()
	register := func(id, role, endpoint string, term uint64) {
		t.Helper()
		if _, err := gw.Register(clustergateway.Registration{ID: id, Kind: "meta", Role: role, Term: term, Endpoint: endpoint, ClusterID: "cluster"}); err != nil {
			t.Fatal(err)
		}
	}
	register("meta-a", "leader", a.URL, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: gwHTTP.URL, ClusterID: "cluster", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: secret, DataRoute: "proxy"})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	handle, err := client.OpenData(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	leader[0].Store(false)
	leader[1].Store(true)
	register("meta-a", "follower", a.URL, 2)
	register("meta-b", "leader", b.URL, 2)
	if _, err := client.Create(ctx, 1, "unknown-result", meta.KindFile, 0600, 0, 0); err == nil {
		t.Fatal("old leader mutation unexpectedly succeeded")
	}
	if creates[1].Load() != 0 || authentications[1].Load() != 0 {
		t.Fatal("mutation was automatically replayed on the new leader")
	}
	entry, err := client.GetAttr(ctx, 1)
	if err != nil || entry.Name != "new-leader" || authentications[1].Load() != 1 {
		t.Fatalf("query did not reconnect/reauthenticate: %+v %v", entry, err)
	}
	if err := handle.Sync(ctx, true); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("old handle crossed sessions: %v", err)
	}
}
