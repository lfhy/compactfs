package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type directFixture struct {
	server       *Server
	client, peer *Client
	fail         *atomic.Bool
	calls        *atomic.Int64
	core         *core.FileSystem
	dataBackends map[string]backend.Backend
	dataAuth     map[string]*directDataAuth
}

func newDirectFixture(t testing.TB, cdc bool, names ...string) *directFixture {
	return newDirectFixtureConfigured(t, cdc, nil, names...)
}

func newDirectFixtureConfigured(t testing.TB, cdc bool, configure func(*ServerConfig), names ...string) *directFixture {
	return newDirectFixtureConfigs(t, cdc, configure, nil, names...)
}

func newDirectFixtureConfigs(t testing.TB, cdc bool, configure func(*ServerConfig), configureStore func(*clusterstore.Config), names ...string) *directFixture {
	return newDirectFixtureWithData(t, cdc, configure, configureStore, nil, nil, names...)
}

// newDirectDiskFixture keeps the same control plane as the ordinary fixture but
// stores every Data replica through backend.Local under root, so a benchmark can
// separate durability (file create, fsync, rename, directory fsync) from the
// in-memory control-plane cost. It refuses an unset root so a run cannot
// silently place write data on a tmpfs.
func newDirectDiskFixture(t testing.TB, root string, cdc bool, names ...string) *directFixture {
	t.Helper()
	if root == "" {
		t.Fatal("local Data fixture requires an explicit disk root")
	}
	return newDirectFixtureWithData(t, cdc, nil, nil, func(tb testing.TB, node string) backend.Backend {
		tb.Helper()
		dir, err := os.MkdirTemp(root, "data-"+node+"-")
		if err != nil {
			tb.Fatalf("create local Data root for %s: %v", node, err)
		}
		tb.Cleanup(func() { _ = os.RemoveAll(dir) })
		local, err := backend.NewLocal(dir)
		if err != nil {
			tb.Fatalf("open local Data backend for %s: %v", node, err)
		}
		return local
	}, nil, names...)
}

func newDirectFixtureWithData(t testing.TB, cdc bool, configure func(*ServerConfig), configureStore func(*clusterstore.Config), dataStore func(testing.TB, string) backend.Backend, configureData func(*clusterdata.ServerConfig), names ...string) *directFixture {
	return newDirectFixtureWithDataAtRoot(t, "", cdc, configure, configureStore, dataStore, configureData, names...)
}

// newDirectFixtureWithDataAtRoot is the crash-reopen form of the ordinary
// fixture. A non-empty root keeps placement.db and meta.db at stable paths so a
// replacement process can reopen the exact durable state. Data member trees are
// still supplied by dataStore; an empty root keeps every path temporary.
func newDirectFixtureWithDataAtRoot(t testing.TB, fixtureRoot string, cdc bool, configure func(*ServerConfig), configureStore func(*clusterstore.Config), dataStore func(testing.TB, string) backend.Backend, configureData func(*clusterdata.ServerConfig), names ...string) *directFixture {
	t.Helper()
	if fixtureRoot != "" {
		if err := os.MkdirAll(fixtureRoot, 0o700); err != nil {
			t.Fatalf("create fixture root: %v", err)
		}
	}
	ctx := context.Background()
	keys := map[string]cluster.NodeKeys{}
	for i, id := range []string{"meta", "d0", "d1", "d2"} {
		keys[id] = cluster.NodeKeys{TokenKey: strings.Repeat(fmt.Sprint(i)+"t", 32), SecretKey: strings.Repeat(fmt.Sprint(i)+"s", 32), ReceiptKey: strings.Repeat(fmt.Sprint(i)+"r", 32)}
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "direct", Incarnation: "epoch1", Nodes: keys})
	if err != nil {
		t.Fatal(err)
	}
	var members []clusterstore.Member
	fail := &atomic.Bool{}
	calls := &atomic.Int64{}
	dataBackends := make(map[string]backend.Backend)
	dataAuth := make(map[string]*directDataAuth)
	for i := 0; i < 3; i++ {
		id := fmt.Sprint("d", i)
		k := keys[id]
		var objects backend.Backend = backend.NewMemory()
		if dataStore != nil {
			objects = dataStore(t, id)
		}
		dataBackends[id] = objects
		auth := &directDataAuth{}
		auth.base = func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
			_, err := authority.VerifyRequest(r, tr.NodeID, string(op), clusterdata.TransferObject(tr))
			return err
		}
		data, err := func() (*clusterdata.Server, error) {
			dataCfg := clusterdata.ServerConfig{NodeID: id, StorageIncarnation: "disk", Backend: objects, StagingDir: t.TempDir(), Authorize: auth.authorize, SignReceipt: func(r clusterdata.Receipt) (string, error) {
				return cluster.SignReceipt(k.ReceiptKey, clusterdata.ReceiptBytes(r)), nil
			}, SignResponse: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer, h http.Header) error {
				_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), id)
				if err != nil {
					return err
				}
				h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, tr, h, 200)))
				return nil
			}}
			if configureData != nil {
				configureData(&dataCfg)
			}
			return clusterdata.NewServer(dataCfg)
		}()
		if err != nil {
			t.Fatal(err)
		}
		dataAuth[id] = auth
		h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if id == "d0" && fail.Load() {
				http.Error(w, "unavailable", 503)
				return
			}
			data.ServeHTTP(w, r)
		}))
		t.Cleanup(h.Close)
		members = append(members, clusterstore.Member{NodeID: id, StorageIncarnation: "disk", Endpoints: []string{h.URL}, Healthy: true})
	}
	dataClient, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: func(r *http.Request, op clusterdata.Operation, tr clusterdata.Transfer) error {
		cr, e := authority.Issue("meta", cluster.Grant{TargetNodeID: tr.NodeID, StorageIncarnation: tr.StorageIncarnation, Operation: string(op), PlanID: "meta", UploadID: tr.UploadID, AttemptID: tr.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(tr)}, Expires: time.Now().Add(time.Minute)})
		if e != nil {
			return e
		}
		return cluster.SignRequest(r, cr, cluster.RequestScope{TargetNodeID: tr.NodeID, Operation: string(op), Object: clusterdata.TransferObject(tr), RequestID: "id"})
	}, VerifyReceipt: func(r clusterdata.Receipt) error {
		return cluster.VerifyReceipt(keys[r.NodeID].ReceiptKey, clusterdata.ReceiptBytes(r), r.Signature)
	}, VerifyResponse: func(r *http.Response, op clusterdata.Operation, tr clusterdata.Transfer) error {
		if configureData == nil {
			// Ordinary fixtures never inspect maintenance responses; keep their
			// existing client identity unchanged.
			return nil
		}
		if r.Request == nil {
			return errors.New("missing data request identity")
		}
		_, secret, err := authority.VerifyCredentials(r.Request.Header.Get(cluster.HeaderAccessKey), r.Request.Header.Get(cluster.HeaderSecurityToken), tr.NodeID)
		if err != nil {
			return err
		}
		return clusterdata.VerifyResponse(secret, r, op, tr)
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(dataClient.Close)
	indexDirectory, metaDirectory := t.TempDir(), t.TempDir()
	if fixtureRoot != "" {
		indexDirectory, metaDirectory = fixtureRoot, fixtureRoot
	}
	storeConfig := clusterstore.Config{Path: filepath.Join(indexDirectory, "index.db"), Nodes: func() []clusterstore.Member { return members }, Client: dataClient}
	if configureStore != nil {
		configureStore(&storeConfig)
	}
	store, err := clusterstore.Open(storeConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	name := "gzip"
	if len(names) != 0 {
		name = names[0]
	}
	encoder, _ := chunk.CPUCodec(name)
	ch := &chunk.Store{Backend: store, Codec: encoder}
	if cdc {
		ch.Chunking = chunk.ChunkingOptions{Mode: "fastcdc", MinSize: 4 << 10, AvgSize: 16 << 10, MaxSize: 32 << 10}
	}
	fs, err := core.New(core.Config{Metadata: &meta.Options{Path: filepath.Join(metaDirectory, "meta.db"), Engine: meta.EngineBolt}, Chunks: ch, ChunkSize: 64 << 10, Chunking: ch.Chunking, Read: &core.ReadConfig{Workers: 1}, Workers: 1, WriteQueue: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	serverConfig := ServerConfig{FileSystem: fs, Store: store, DataKeys: keys, Encoder: name, Authority: authority, ClusterID: "direct", NodeID: "meta", Keys: map[string]cluster.Identity{"writer": {Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}}}}
	if configure != nil {
		configure(&serverConfig)
	}
	server, err := NewServer(serverConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(context.Background()) })
	h := httptest.NewServer(server)
	t.Cleanup(h.Close)
	dial := func() *Client {
		c, err := Dial(ctx, ClientConfig{Server: h.URL, ClusterID: "direct", NodeID: "meta", AccessKeyID: "writer", SecretAccessKey: integrationSecret})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	return &directFixture{server: server, client: dial(), peer: dial(), fail: fail, calls: calls, core: fs, dataBackends: dataBackends, dataAuth: dataAuth}
}

func TestDirectCompleteOverwriteNeedsOnlyRF3Uploads(t *testing.T) {
	for _, name := range []string{"raw", "gzip"} {
		t.Run(name, func(t *testing.T) {
			f := newDirectFixture(t, false, name)
			ctx := context.Background()
			file, err := f.client.CreateData(ctx, 1, "overwrite", 0600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, bytes.Repeat([]byte{'A'}, 64<<10), 0); err != nil {
				t.Fatal(err)
			}
			before := f.calls.Load()
			want := bytes.Repeat([]byte{'B'}, 64<<10)
			if _, err := file.WriteAt(ctx, want, 0); err != nil {
				t.Fatal(err)
			}
			if got := f.calls.Load() - before; got != 3 {
				t.Fatalf("full overwrite issued %d Data requests, want three PUTs", got)
			}
			if _, err := file.WriteAt(ctx, []byte("partial"), 20); err != nil {
				t.Fatal(err)
			}
			copy(want[20:], "partial")
			peer, err := f.peer.OpenData(ctx, file.Inode())
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(want))
			if n, err := peer.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
			}
		})
	}
}

func TestDirectWritesSelectPublicEndpointAndCacheWithoutReplayingPUT(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()
	for i := range f.server.cfg.Store.Members() {
		members := f.server.cfg.Store.Members()
		members[i].Endpoints = []string{unreachable, members[i].Endpoints[0]}
	}
	file, err := f.client.CreateData(ctx, 1, "public-only", 0600)
	if err != nil {
		t.Fatal(err)
	}
	before := f.calls.Load()
	want := bytes.Repeat([]byte{'A'}, 64<<10)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if got := f.calls.Load() - before; got != 6 {
		t.Fatalf("first write: %d reachable requests, want HEAD+PUT per Data", got)
	}
	before = f.calls.Load()
	want = bytes.Repeat([]byte{'B'}, 64<<10)
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	if got := f.calls.Load() - before; got != 3 {
		t.Fatalf("cached write: %d reachable requests, want one PUT per Data", got)
	}
	peer, err := f.peer.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if n, err := peer.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("public readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
	}
}
func TestDirectRF3SharedSparseOverwriteAndFailure(t *testing.T) {
	for _, cdc := range []bool{false, true} {
		t.Run(fmt.Sprint("cdc=", cdc), func(t *testing.T) {
			f := newDirectFixture(t, cdc)
			ctx := context.Background()
			file, err := f.client.CreateData(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := f.peer.OpenData(ctx, file.Inode())
			if err != nil {
				t.Fatal(err)
			}
			want := bytes.Repeat([]byte("content hello world"), 11000)
			if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
				t.Fatalf("write %d: %v", n, err)
			}
			if _, err := peer.WriteAt(ctx, []byte("overwritten"), 4100); err != nil {
				t.Fatal(err)
			}
			copy(want[4100:], []byte("overwritten"))
			if _, err := file.WriteAt(ctx, []byte("tail"), int64(len(want)+10000)); err != nil {
				t.Fatal(err)
			}
			want = append(want, make([]byte, 10000)...)
			want = append(want, []byte("tail")...)
			got := make([]byte, len(want)+1)
			n, err := peer.ReadAt(ctx, got, 0)
			if n != len(want) || !errors.Is(err, io.EOF) || !bytes.Equal(got[:n], want) {
				t.Fatalf("read n=%d err=%v equal=%v", n, err, bytes.Equal(got[:n], want))
			}
			if f.calls.Load() == 0 {
				t.Fatal("no direct Data traffic")
			}
			f.fail.Store(true)
			got = make([]byte, len(want))
			if _, err := peer.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("replica fallback %v", err)
			}
			if _, err := file.WriteAt(ctx, []byte("missing-replica-new"), 0); err == nil {
				t.Fatal("RF2 write acknowledged")
			}
			f.fail.Store(false)
			got = make([]byte, len(want))
			if _, err := peer.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatal("failed write changed file")
			}
			if err := file.Truncate(ctx, 10); err != nil {
				t.Fatal(err)
			}
			got = make([]byte, 11)
			n, err = peer.ReadAt(ctx, got, 0)
			if n != 10 || !errors.Is(err, io.EOF) || !bytes.Equal(got[:n], want[:10]) {
				t.Fatalf("truncate view %d %v", n, err)
			}
		})
	}
}
func TestDirectLeaseRevokesAndBlocksConflicts(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	data, err := f.client.CreateData(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	file := data.(*File)
	peer, err := f.peer.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	r, err := file.call(ctx, "direct.begin", request{Offset: 0, Size: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.Truncate(ctx, 20); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("truncate escaped lease: %v", err)
	}
	if err := f.peer.Rename(ctx, file.Inode(), 1, "moved"); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("rename escaped lease: %v", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.(*File).call(ctx, "direct.commit", request{Lease: r.Direct.ID}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("stale lease accepted: %v", err)
	}
	if _, err := peer.WriteAt(ctx, []byte("okay"), 0); err != nil {
		t.Fatal(err)
	}
}

func TestTransferGateWaitDoesNotHoldStateMutex(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	client := f.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	data, err := client.CreateData(ctx, 1, "gated-transfer", 0)
	if err != nil {
		t.Fatal(err)
	}
	r, err := data.(*File).call(ctx, "write.plan", request{Offset: 0, Size: 4, Hash: chunk.Hash([]byte("data"))})
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	entered := make(chan struct{})
	release := make(chan struct{})
	f.server.cfg.Gate = func(ctx context.Context) error {
		if calls.Add(1) == 2 {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	result := make(chan error, 1)
	go func() {
		_, err := client.transfer(ctx, *r.Plan, []byte("data"))
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("transfer commit gate was not entered")
	}
	couldLock := f.server.mu.TryLock()
	if couldLock {
		f.server.mu.Unlock()
	}
	close(release)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("gated transfer: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("gated transfer did not finish")
	}
	if !couldLock {
		t.Fatal("transfer commit gate held the namespace state mutex")
	}
}

func TestAuthorityGateRevokesAlreadyIssuedFileTransfer(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	client := f.dial("writer", nil)
	ctx := context.Background()
	data, err := client.CreateData(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	file := data.(*File)
	r, err := file.call(ctx, "write.plan", request{Offset: 0, Size: 4, Hash: chunk.Hash([]byte("data"))})
	if err != nil {
		t.Fatal(err)
	}
	f.server.cfg.Gate = func(context.Context) error { return errors.New("indeterminate authority") }
	if _, err := client.GetAttr(ctx, file.Inode()); err == nil {
		t.Fatal("cached RAM metadata served after gate closed")
	}
	if _, err := client.transfer(ctx, *r.Plan, []byte("data")); err == nil {
		t.Fatal("issued transfer bypassed authority gate")
	}
	f.server.cfg.Gate = nil
}
