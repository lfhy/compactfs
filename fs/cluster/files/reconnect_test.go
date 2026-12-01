package files

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
)

// Reconnection tests use the production authenticated WebSocket protocol. The
// handler can accept a mutation and lose only its response without replacing
// the listener.
type reconnectFixture struct {
	client          *Client
	authentications atomic.Int64
	volume          atomic.Pointer[VolumeInfo]
	handler         func(context.Context, string, json.RawMessage) (any, error)
}

func newReconnectFixture(t *testing.T, configure ...func(*VolumeInfo, *ClientConfig)) *reconnectFixture {
	t.Helper()
	f := &reconnectFixture{}
	format, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	f.volume.Store(&VolumeInfo{Version: Version, VolumeID: "stable-volume", Format: format, Encoder: "raw", MaxIO: DefaultMaxIO})
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "reconnect", NodeID: "meta",
		Authenticate: func(key, token string) (cluster.Identity, error) {
			f.authentications.Add(1)
			if key != "writer" {
				return cluster.Identity{}, errors.New("unknown key")
			}
			return cluster.Identity{Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}, nil
		}, Handler: func(ctx context.Context, _ cluster.Principal, method string, raw json.RawMessage) (any, error) {
			if method == "volume" {
				return reply{Volume: f.volume.Load()}, nil
			}
			if method == "session.close" || method == "heartbeat" {
				return reply{}, nil
			}
			return f.handler(ctx, method, raw)
		}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(rpc)
	f.handler = func(_ context.Context, method string, _ json.RawMessage) (any, error) {
		switch method {
		case "getattr", "lookup":
			return reply{Entry: meta.Entry{Inode: 1, Name: "root"}}, nil
		case "open":
			return reply{Handle: "old-session-handle", Entry: meta.Entry{Inode: 1}}, nil
		default:
			return reply{}, nil
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := ClientConfig{Server: server.URL, ClusterID: "reconnect", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret}
	for _, apply := range configure {
		apply(f.volume.Load(), &cfg)
	}
	f.client, err = Dial(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = f.client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rpc.Close(ctx)
		server.Close()
	})
	return f
}

func (f *reconnectFixture) disconnect() {
	f.client.connectionMu.RLock()
	rpc := f.client.rpc
	f.client.connectionMu.RUnlock()
	_ = rpc.Close()
}

func TestReconnectQueryReauthenticatesAndRetainsStaleHandle(t *testing.T) {
	f := newReconnectFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	handle, err := f.client.OpenData(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	f.disconnect()
	var wg sync.WaitGroup
	errorsOut := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := f.client.GetAttr(ctx, 1); errorsOut <- err }()
	}
	wg.Wait()
	close(errorsOut)
	for err := range errorsOut {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := f.authentications.Load(); got != 2 {
		t.Fatalf("expected one fresh authentication, got %d", got)
	}
	if err := handle.Sync(ctx, true); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("old session handle: %v", err)
	}
	file := handle.(*File)
	if err := file.Close(ctx); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale close: %v", err)
	}
	if file.closed {
		t.Fatal("failed close discarded the old handle")
	}
	if _, err := f.client.OpenData(ctx, 1); err != nil {
		t.Fatal(err)
	}
}

func TestReconnectNeverReplaysUnknownMutation(t *testing.T) {
	f := newReconnectFixture(t)
	var commits atomic.Int64
	committed := make(chan struct{})
	previous := f.handler
	f.handler = func(ctx context.Context, method string, raw json.RawMessage) (any, error) {
		if method != "create" {
			return previous(ctx, method, raw)
		}
		commits.Add(1)
		close(committed)
		<-ctx.Done() // The mutation was accepted, but its response is lost.
		return reply{Entry: meta.Entry{Inode: 2}}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := f.client.Create(ctx, 1, "once", meta.KindFile, 0600, 0, 0); done <- err }()
	select {
	case <-committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	f.disconnect()
	if err := <-done; err == nil {
		t.Fatal("lost mutation response must be returned to caller")
	}
	if f.authentications.Load() != 1 {
		t.Fatal("mutation triggered reconnection/replay")
	}
	if _, err := f.client.GetAttr(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if commits.Load() != 1 {
		t.Fatalf("mutation replayed %d times", commits.Load())
	}
}

func TestReconnectNeverReplaysUnknownConditionalMutation(t *testing.T) {
	version := meta.EntryVersion{Inode: 7, Digest: strings.Repeat("4", 64)}
	for _, test := range []struct {
		name   string
		method string
		call   func(context.Context, *Client) error
	}{
		{
			name:   "rename_entry",
			method: "rename_entry",
			call: func(ctx context.Context, client *Client) error {
				return client.RenameEntryCAS(ctx, 1, "source", 1, "target", version, version)
			},
		},
		{
			name:   "unlink",
			method: "unlink",
			call: func(ctx context.Context, client *Client) error {
				return client.UnlinkEntryCAS(ctx, 1, "target", meta.UnlinkAny, version)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
				volume.EntryVersioning = true
			})
			var commits atomic.Int64
			committed := make(chan struct{})
			previous := f.handler
			f.handler = func(ctx context.Context, method string, raw json.RawMessage) (any, error) {
				if method != test.method {
					return previous(ctx, method, raw)
				}
				commits.Add(1)
				close(committed)
				<-ctx.Done() // The conditional mutation was accepted; only its response is lost.
				return reply{}, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- test.call(ctx, f.client) }()
			select {
			case <-committed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			f.disconnect()
			if err := <-done; err == nil {
				t.Fatal("lost conditional mutation response must be returned to caller")
			}
			if f.authentications.Load() != 1 {
				t.Fatal("conditional mutation triggered reconnection/replay")
			}
			if _, err := f.client.GetAttr(ctx, 1); err != nil {
				t.Fatal(err)
			}
			if commits.Load() != 1 {
				t.Fatalf("conditional mutation replayed %d times", commits.Load())
			}
		})
	}
}

func TestReconnectRejectsEntryVersioningDowngrade(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.EntryVersioning = true
	})
	f.disconnect()
	next := *f.volume.Load()
	next.EntryVersioning = false
	f.volume.Store(&next)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("entry-version capability downgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 {
		t.Fatal("downgraded server installed as live session")
	}
}

func TestReconnectRejectsEntryPathVersioningDowngrade(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.EntryVersioning = true
		volume.EntryPathVersioning = true
	})
	f.disconnect()
	next := *f.volume.Load()
	next.EntryPathVersioning = false
	f.volume.Store(&next)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("entry-path capability downgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 {
		t.Fatal("downgraded server installed as live session")
	}
}

func TestEntryVersionRejectsMissingOrZeroReply(t *testing.T) {
	for name, response := range map[string]reply{
		"missing":   {},
		"zero":      {Version: &meta.EntryVersion{}},
		"malformed": {Version: &meta.EntryVersion{Inode: 2, Digest: "not-a-digest"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
				volume.EntryVersioning = true
			})
			f.handler = func(context.Context, string, json.RawMessage) (any, error) {
				return response, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := f.client.EntryVersion(ctx, 1, "entry"); err == nil {
				t.Fatalf("accepted malformed %s version reply", name)
			}
		})
	}
}

func TestReconnectRejectsChangedVolumeOrNamespace(t *testing.T) {
	for _, changed := range []string{"volume", "namespace", "format", "protocol", "writer_renew"} {
		t.Run(changed, func(t *testing.T) {
			f := newReconnectFixture(t)
			next := *f.volume.Load()
			switch changed {
			case "volume":
				next.VolumeID = "different-volume"
			case "namespace":
				next.NamespaceID = "different-namespace"
				next.Version = NamespaceVersion
			case "format":
				next.Format.ChunkSize *= 2
			case "protocol":
				next.Version = 99
			case "writer_renew":
				next.WriterRenew = true
			}
			f.volume.Store(&next)
			f.disconnect()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
				t.Fatalf("identity mismatch: %v", err)
			}
			if f.client.connectionGeneration() != 1 {
				t.Fatal("changed volume installed as live session")
			}
		})
	}
}

func TestReconnectRejectsWriterObjectRenewalDowngrade(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.WriterRenewObjects = true
	})
	next := *f.volume.Load()
	next.WriterRenewObjects = false
	f.volume.Store(&next)
	f.disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("writer object renewal downgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 {
		t.Fatal("downgraded capability installed as live session")
	}
}

func TestReconnectRejectsCreateWithLeaseDowngrade(t *testing.T) {
	f := newReconnectFixture(t, func(volume *VolumeInfo, _ *ClientConfig) {
		volume.CreateWithLease = true
	})
	next := *f.volume.Load()
	next.CreateWithLease = false
	f.volume.Store(&next)
	f.disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := f.client.GetAttr(ctx, 1); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("create-with-lease downgrade: %v", err)
	}
	if f.client.connectionGeneration() != 1 {
		t.Fatal("downgraded create-with-lease capability installed as live session")
	}
}

func TestReplayableMethodBoundary(t *testing.T) {
	for _, method := range []string{"volume", "getattr", "lookup", "readdir", "entry_version", "heartbeat", "compute.members"} {
		if !replayableQuery(method) {
			t.Errorf("query %s cannot reconnect", method)
		}
	}
	for _, method := range []string{"create", "create_data", "open", "write.plan", "direct.write.plan", "direct.write.commit", "direct.write.abort", "direct.renew", "direct.renew_object", "file.sync", "file.close", "file.truncate", "lease.renew", "rename", "rename_entry", "unlink", "remove", "setattr", "sync", "compute.plan", "future.method"} {
		if replayableQuery(method) {
			t.Errorf("operation %s would be replayed", method)
		}
	}
}
