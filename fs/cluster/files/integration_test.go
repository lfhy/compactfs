package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	aferoexport "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/export/blk"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

const integrationSecret = "0123456789abcdef0123456789abcdef"

type integrationFixture struct {
	tb      testing.TB
	storage *core.FileSystem
	raw     *writer.Store
	server  *Server
	http    *httptest.Server
	clients []*Client
	closed  bool
}

func newIntegrationFixture(tb testing.TB, root string, staged bool, chunkSize int, history ...bool) *integrationFixture {
	return newIntegrationFixtureConfigured(tb, root, staged, chunkSize, nil, history...)
}

func newIntegrationFixtureConfigured(tb testing.TB, root string, staged bool, chunkSize int, configure func(*ServerConfig), history ...bool) *integrationFixture {
	tb.Helper()
	objects, err := backend.NewLocal(filepath.Join(root, "objects"))
	if err != nil {
		tb.Fatal(err)
	}
	metadataPath := filepath.Join(root, "metadata.db")
	var raw *writer.Store
	if staged {
		raw, err = writer.Open(filepath.Join(root, "raw"), 64<<20, metadataPath)
		if err != nil {
			tb.Fatal(err)
		}
	}
	config := core.Config{
		Metadata: &meta.Options{Path: metadataPath, Engine: meta.EngineBolt},
		Chunks:   &chunk.Store{Backend: objects, Codec: codec.Raw{}}, Staging: raw,
		ChunkSize: chunkSize, Workers: 2, WriteQueue: 8,
		Read: &core.ReadConfig{CacheBytes: int64(4 * chunkSize), Workers: 2},
	}
	if len(history) > 0 && history[0] {
		config.History = &core.HistoryConfig{MaxVersions: 64}
	}
	storage, err := core.New(config)
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		tb.Fatal(err)
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: "integration", Incarnation: "fixture-v1",
		Nodes: map[string]cluster.NodeKeys{"meta": {
			TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32),
		}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	serverConfig := ServerConfig{FileSystem: storage, Authority: authority, ClusterID: "integration", NodeID: "meta", Keys: map[string]cluster.Identity{
		"writer": {Principal: "writer", SecretAccessKey: integrationSecret, Roles: []string{"client"}},
		"reader": {Principal: "reader", SecretAccessKey: integrationSecret, Roles: []string{"reader"}},
	}}
	if configure != nil {
		configure(&serverConfig)
	}
	server, err := NewServer(serverConfig)
	if err != nil {
		_ = storage.Close()
		tb.Fatal(err)
	}
	f := &integrationFixture{tb: tb, storage: storage, raw: raw, server: server, http: httptest.NewServer(server)}
	tb.Cleanup(func() { f.close() })
	return f
}

func (f *integrationFixture) dial(key string, httpClient *http.Client) *Client {
	f.tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := Dial(ctx, ClientConfig{Server: f.http.URL, ClusterID: "integration", NodeID: "meta", AccessKeyID: key, SecretAccessKey: integrationSecret, HTTPClient: httpClient})
	if err != nil {
		f.tb.Fatal(err)
	}
	f.clients = append(f.clients, c)
	return c
}

func (f *integrationFixture) close() {
	f.tb.Helper()
	if f.closed {
		return
	}
	f.closed = true
	for _, c := range f.clients {
		if err := c.Close(); err != nil {
			f.tb.Errorf("close client: %v", err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := f.server.Close(ctx); err != nil {
		f.tb.Errorf("close server: %v", err)
	}
	f.http.Close()
	if err := f.storage.Close(); err != nil {
		f.tb.Errorf("close core: %v", err)
	}
	if f.raw != nil {
		if err := f.raw.Close(); err != nil {
			f.tb.Errorf("close staging: %v", err)
		}
	}
}

func requireReadAt(t *testing.T, file interface {
	ReadAt([]byte, int64) (int, error)
}, want []byte) {
	t.Helper()
	got := bytes.Repeat([]byte{0xaa}, len(want)+1)
	n, err := file.ReadAt(got, 0)
	if n != len(want) || !errors.Is(err, io.EOF) || !bytes.Equal(got[:n], want) {
		diff := -1
		for i := 0; i < n && i < len(want); i++ {
			if got[i] != want[i] {
				diff = i
				break
			}
		}
		if diff >= 0 {
			t.Fatalf("readback: bytes=%d want=%d err=%v first_diff=%d got=%x want=%x", n, len(want), err, diff, got[diff:min(diff+16, n)], want[diff:min(diff+16, len(want))])
		}
		t.Fatalf("readback: bytes=%d want=%d err=%v", n, len(want), err)
	}
}

func TestTwoClientsAferoWritesSparseRenameAndPersistentRestart(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staging=%t", staged), func(t *testing.T) {
			const cs = 64 << 10
			root := t.TempDir()
			fixture := newIntegrationFixture(t, root, staged, cs)
			c1, c2 := fixture.dial("writer", nil), fixture.dial("writer", nil)
			fs1, err := aferoexport.New(c1, aferoexport.Options{SyncBackend: true})
			if err != nil {
				t.Fatal(err)
			}
			fs2, err := aferoexport.New(c2, aferoexport.Options{SyncBackend: true})
			if err != nil {
				t.Fatal(err)
			}
			defer fs1.Close()
			defer fs2.Close()
			one, err := fs1.Create("/shared")
			if err != nil {
				t.Fatal(err)
			}
			two, err := fs2.OpenFile("/shared", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			want := make([]byte, 3*cs)
			if err := one.Truncate(int64(len(want))); err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewSource(713))
			for i := range 40 {
				off := rng.Intn(len(want) - cs/2)
				payload := make([]byte, 1+rng.Intn(cs/2))
				_, _ = rng.Read(payload)
				file := one
				if i%2 != 0 {
					file = two
				}
				if n, err := file.WriteAt(payload, int64(off)); err != nil || n != len(payload) {
					t.Fatalf("write %d: n=%d err=%v", i, n, err)
				}
				copy(want[off:], payload)
				if i%8 == 0 {
					requireReadAt(t, two, want)
				}
			}
			// Concurrent writes to disjoint ranges of the same chunk must merge.
			var wg sync.WaitGroup
			errorsOut := make(chan error, 8)
			for i := range 8 {
				payload := bytes.Repeat([]byte{byte(i + 1)}, cs/8)
				copy(want[i*cs/8:], payload)
				wg.Add(1)
				go func(i int, payload []byte) {
					defer wg.Done()
					file := one
					if i%2 != 0 {
						file = two
					}
					_, err := file.WriteAt(payload, int64(i*cs/8))
					errorsOut <- err
				}(i, payload)
			}
			wg.Wait()
			close(errorsOut)
			for err := range errorsOut {
				if err != nil {
					t.Fatal(err)
				}
			}
			requireReadAt(t, two, want)
			// An overlapping network write is serialized as one whole operation.
			a, b := bytes.Repeat([]byte("A"), cs/4), bytes.Repeat([]byte("B"), cs/4)
			results := make(chan error, 2)
			go func() { _, err := one.WriteAt(a, cs); results <- err }()
			go func() { _, err := two.WriteAt(b, cs); results <- err }()
			for range 2 {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			got := make([]byte, len(a))
			if _, err := two.ReadAt(got, cs); err != nil || !bytes.Equal(got, a) && !bytes.Equal(got, b) {
				t.Fatalf("overlapping write torn: %v", err)
			}
			copy(want[cs:], got)
			if err := one.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := two.WriteAt([]byte("survives-peer-close"), cs+37); err != nil {
				t.Fatal(err)
			}
			copy(want[cs+37:], "survives-peer-close")
			if err := two.Truncate(cs + 111); err != nil {
				t.Fatal(err)
			}
			want = want[:cs+111]
			if err := two.Truncate(5*cs + 333); err != nil {
				t.Fatal(err)
			}
			want = append(want, make([]byte, 5*cs+333-len(want))...)
			if _, err := two.WriteAt([]byte("sparse-tail"), 5*cs+322); err != nil {
				t.Fatal(err)
			}
			copy(want[5*cs+322:], "sparse-tail")
			if err := fs2.Rename("/shared", "/renamed"); err != nil {
				t.Fatal(err)
			}
			requireReadAt(t, two, want)
			if err := two.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := fs2.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := two.Close(); err != nil {
				t.Fatal(err)
			}
			if err := fs1.Close(); err != nil {
				t.Fatal(err)
			}
			if err := fs2.Close(); err != nil {
				t.Fatal(err)
			}
			volumeID := c1.VolumeID()
			fixture.close()
			restarted := newIntegrationFixture(t, root, staged, cs)
			client := restarted.dial("writer", nil)
			if client.VolumeID() != volumeID {
				t.Fatal("persistent volume identity changed")
			}
			adapter, err := aferoexport.New(client)
			if err != nil {
				t.Fatal(err)
			}
			defer adapter.Close()
			readback, err := adapter.Open("/renamed")
			if err != nil {
				t.Fatal(err)
			}
			requireReadAt(t, readback, want)
			if err := readback.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRemoteStatFSReportsAuthoritativeCapacity(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	client := fixture.dial("reader", nil)
	stats, err := client.StatFS(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.BlockSize == 0 || stats.TotalBytes == 0 || stats.FreeBytes == 0 || stats.AvailableBytes == 0 {
		t.Fatalf("remote statfs=%+v; want non-zero capacity", stats)
	}
	if stats.AvailableBytes > stats.FreeBytes || stats.FreeBytes > stats.TotalBytes {
		t.Fatalf("remote statfs has invalid free ordering: %+v", stats)
	}
}

func TestTwoClientsBlockVolumeSharesRandomWritesAndTrim(t *testing.T) {
	const cs = 64 << 10
	fixture := newIntegrationFixture(t, t.TempDir(), true, cs)
	c1, c2 := fixture.dial("writer", nil), fixture.dial("writer", nil)
	ctx := context.Background()
	one, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: c1, Name: "disk", Size: 8 * cs, SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	two, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: c2, Name: "disk", SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, one.Size())
	rng := rand.New(rand.NewSource(808))
	for i := range 24 {
		off := rng.Intn(len(want)/512-12) * 512
		payload := make([]byte, (1+rng.Intn(12))*512)
		_, _ = rng.Read(payload)
		v := one
		if i%2 != 0 {
			v = two
		}
		if _, err := v.WriteAt(ctx, payload, int64(off)); err != nil {
			t.Fatal(err)
		}
		copy(want[off:], payload)
	}
	if err := one.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := two.Trim(ctx, cs-512, cs+1024); err != nil {
		t.Fatal(err)
	}
	clear(want[cs-512 : 2*cs+512])
	if err := two.Zero(ctx, 3*cs+512, 3*512, true); err != nil {
		t.Fatal(err)
	}
	clear(want[3*cs+512 : 3*cs+4*512])
	if err := two.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := two.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("block readback mismatch: %v", err)
	}
	if err := two.Close(ctx); err != nil {
		t.Fatal(err)
	}
	readonly, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: c2, Name: "disk", ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readonly.WriteAt(ctx, []byte("no"), 0); !errors.Is(err, syscall.EROFS) {
		t.Fatalf("readonly block write: %v", err)
	}
	if err := readonly.Close(ctx); err != nil {
		t.Fatal(err)
	}
	reader := fixture.dial("reader", nil)
	readerVolume, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: reader, Name: "disk", ReadOnly: true})
	if err != nil {
		t.Fatalf("reader identity cannot open existing read-only block volume: %v", err)
	}
	if _, err := readerVolume.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reader block readback: %v", err)
	}
	if err := readerVolume.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestAferoAndBlockExportsShareOneRemoteInode(t *testing.T) {
	const cs = 64 << 10
	fixture := newIntegrationFixture(t, t.TempDir(), true, cs)
	blockClient, fileClient := fixture.dial("writer", nil), fixture.dial("writer", nil)
	ctx := context.Background()
	volume, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: blockClient, Name: "shared", Size: 4 * cs, SyncBackend: true})
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := aferoexport.New(fileClient)
	if err != nil {
		t.Fatal(err)
	}
	defer adapter.Close()
	file, err := adapter.OpenFile("/.blk/shared", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, volume.Size())
	a, b := bytes.Repeat([]byte("block"), 1000), bytes.Repeat([]byte("file"), 777)
	if _, err := volume.WriteAt(ctx, a, cs-1700); err != nil {
		t.Fatal(err)
	}
	copy(want[cs-1700:], a)
	if _, err := file.WriteAt(b, cs+123); err != nil {
		t.Fatal(err)
	}
	copy(want[cs+123:], b)
	if err := volume.Close(ctx); err != nil {
		t.Fatal(err)
	}
	requireReadAt(t, file, want)
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}
