package option_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/export/blk"
	compactfuse "github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

type remoteNamespaceFixture struct {
	url         string
	credentials map[string]string
}

func newRemoteNamespaceFixture(t *testing.T) remoteNamespaceFixture {
	t.Helper()
	secret := strings.Repeat("test-client-secret", 3)
	keys := cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "export-scopes", Incarnation: "epoch1", Nodes: map[string]cluster.NodeKeys{"meta": keys}})
	if err != nil {
		t.Fatal(err)
	}
	engine := meta.NewMemoryEngine()
	t.Cleanup(func() { _ = engine.Close() })
	identities := map[string]cluster.Identity{
		"root": {Principal: "default", SecretAccessKey: secret, Roles: []string{"client"}},
		"a":    {Principal: "user-a", NamespaceID: "scope-a", SecretAccessKey: secret, Roles: []string{"client"}},
		"b":    {Principal: "user-b", NamespaceID: "scope-b", SecretAccessKey: secret, Roles: []string{"client"}},
	}
	newService := func(namespace string, children map[string]*clusterfs.Server) *clusterfs.Server {
		t.Helper()
		scoped, err := meta.Scope(engine, namespace)
		if err != nil {
			t.Fatal(err)
		}
		ns, err := meta.OpenNamespace(context.Background(), scoped)
		if err != nil {
			t.Fatal(err)
		}
		storage, err := core.New(option.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: testWindow, Read: &option.ReadConfig{Workers: 1}, Workers: 1, WriteQueue: 4, SyncBackend: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = storage.Close() })
		if _, err := ns.EnableChangeJournal(64); err != nil {
			t.Fatal(err)
		}
		service, err := clusterfs.NewServer(clusterfs.ServerConfig{NamespaceID: namespace, Namespaces: children, FileSystem: storage, Authority: authority, ClusterID: "export-scopes", NodeID: "meta", Keys: identities, ReadMetadataChanges: func(ctx context.Context, after meta.ChangeCursor, limit int) (meta.ChangePage, error) {
			if err := ctx.Err(); err != nil {
				return meta.ChangePage{}, err
			}
			return ns.ReadChanges(after, limit)
		}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = service.Close(context.Background()) })
		return service
	}
	a, b := newService("scope-a", nil), newService("scope-b", nil)
	root := newService("", map[string]*clusterfs.Server{"scope-a": a, "scope-b": b})
	h := httptest.NewServer(root)
	t.Cleanup(h.Close)
	paths := map[string]string{}
	for key, identity := range identities {
		cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "client", ClusterID: "export-scopes", Incarnation: "epoch1", MetaNodeID: "meta", MetaServer: h.URL, AccessKeyID: key, SecretAccessKey: identity.SecretAccessKey, MultiUser: true, Namespaces: map[string]string{"": "", "team-a": "scope-a", "team-b": "scope-b"}, NamespaceID: identity.NamespaceID}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		encoded, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		paths[key] = filepath.Join(t.TempDir(), "client.json")
		if err := os.WriteFile(paths[key], encoded, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return remoteNamespaceFixture{url: h.URL, credentials: paths}
}

// This exercises each public adapter over actual WebSocket control and HTTP
// file streams. It needs neither a FUSE kernel mount nor an NBD device.
func TestRemoteNamespaceOptionsReachAllExports(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{"afero", "blk", "fuse"} {
		t.Run(kind, func(t *testing.T) {
			fixture := newRemoteNamespaceFixture(t)
			var readers []func(int) ([]byte, error)
			var finish []func()
			payloads := [][]byte{bytes.Repeat([]byte("A private payload "), 256), bytes.Repeat([]byte("B different payload "), 256)}
			for i, key := range []string{"a", "b"} {
				remote := option.RemoteConfig{CredentialsFile: fixture.credentials[key]}
				if key == "a" {
					remote.NamespaceID = "scope-a" // explicit assertion; B infers it from credentials
					remote.MetadataCache = &option.MetadataCacheConfig{TTL: time.Second}
				}
				storage, err := clusterfs.Open(ctx, option.Config{}, option.WithRemote(remote))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = storage.Close() })
				write, read, close := openRemoteNamespaceExport(t, kind, storage, true)
				if err := write(payloads[i]); err != nil {
					t.Fatalf("namespace %s write: %v", key, err)
				}
				readers, finish = append(readers, read), append(finish, close)
			}
			for i, read := range readers {
				got, err := read(len(payloads[i]))
				if err != nil || !bytes.Equal(got, payloads[i]) {
					t.Fatalf("namespace %d mixed content: bytes=%d err=%v", i, len(got), err)
				}
				finish[i]()
			}
			// A new connection and adapter must recover the same namespace, while
			// the default identity cannot resolve either namespace's file/volume.
			for i, key := range []string{"a", "b"} {
				remote := option.RemoteConfig{CredentialsFile: fixture.credentials[key]}
				if key == "a" {
					remote.MetadataCache = &option.MetadataCacheConfig{TTL: time.Second}
				}
				storage, err := clusterfs.Open(ctx, option.Config{}, option.WithRemote(remote))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = storage.Close() })
				_, read, _ := openRemoteNamespaceExport(t, kind, storage, false)
				got, err := read(len(payloads[i]))
				if err != nil || !bytes.Equal(got, payloads[i]) {
					t.Fatalf("namespace %s reopen: bytes=%d err=%v", key, len(got), err)
				}
			}
			root, err := clusterfs.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{CredentialsFile: fixture.credentials["root"]}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = root.Close() })
			name := "payload"
			if kind == "blk" {
				name = ".blk"
			}
			if _, err := root.Lookup(ctx, 1, name); !errors.Is(err, syscall.ENOENT) {
				t.Fatalf("default identity resolved named namespace %q: %v", name, err)
			}
			wrong, err := clusterfs.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{CredentialsFile: fixture.credentials["a"], NamespaceID: "scope-b"}))
			if wrong != nil {
				_ = wrong.Close()
			}
			if err == nil {
				t.Fatal("RemoteConfig namespace assertion accepted a different credential scope")
			}
		})
	}
}

func openRemoteNamespaceExport(t *testing.T, kind string, storage core.Access, create bool) (func([]byte) error, func(int) ([]byte, error), func()) {
	t.Helper()
	ctx := context.Background()
	var write func([]byte) error
	var read func(int) ([]byte, error)
	var close func() error
	switch kind {
	case "afero":
		view, err := compactafero.New(storage)
		if err != nil {
			t.Fatal(err)
		}
		flags := os.O_RDONLY
		if create {
			flags = os.O_CREATE | os.O_RDWR
		}
		file, err := view.OpenFile("payload", flags, 0o600)
		if err != nil {
			_ = view.Close()
			t.Fatal(err)
		}
		write = func(data []byte) error {
			if _, err := file.WriteAt(data, 0); err != nil {
				return err
			}
			return file.Sync()
		}
		read = func(size int) ([]byte, error) {
			data := make([]byte, size)
			_, err := file.ReadAt(data, 0)
			return data, err
		}
		close = func() error { return errors.Join(file.Close(), view.Close()) }
	case "blk":
		size := int64(0)
		if create {
			size = 2 * testWindow
		}
		volume, err := blk.Open(ctx, blk.VolumeConfig{FileSystem: storage, Name: "disk", Size: size})
		if err != nil {
			t.Fatal(err)
		}
		write = func(data []byte) error {
			if _, err := volume.WriteAt(ctx, data, 0); err != nil {
				return err
			}
			return volume.Flush(ctx)
		}
		read = func(size int) ([]byte, error) {
			data := make([]byte, size)
			_, err := volume.ReadAt(ctx, data, 0)
			return data, err
		}
		close = func() error { return volume.Close(ctx) }
	case "fuse":
		entry, err := storage.Lookup(ctx, 1, "payload")
		if create {
			entry, err = storage.Create(ctx, 1, "payload", meta.KindFile, 0o600, 0, 0)
		}
		if err != nil {
			t.Fatal(err)
		}
		node := &compactfuse.Node{FS: storage, Entry: entry}
		file, _, status := node.Open(ctx, 0)
		if status != 0 {
			t.Fatal(status)
		}
		handle := file.(*compactfuse.Handle)
		write = func(data []byte) error {
			if _, status := handle.Write(ctx, data, 0); status != 0 {
				return status
			}
			if status := handle.Fsync(ctx, 0); status != 0 {
				return status
			}
			return nil
		}
		read = func(size int) ([]byte, error) {
			dest := make([]byte, size)
			result, status := handle.Read(ctx, dest, 0)
			if status != 0 {
				return nil, status
			}
			defer result.Done()
			data, readStatus := result.Bytes(dest)
			if readStatus != gofuse.OK {
				return nil, fmt.Errorf("FUSE read: %s", readStatus)
			}
			return bytes.Clone(data), nil
		}
		close = func() error {
			if status := handle.Release(ctx); status != 0 {
				return status
			}
			return nil
		}
	default:
		t.Fatalf("unknown export %q", kind)
	}
	var once sync.Once
	finish := func() {
		once.Do(func() {
			if err := close(); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(finish)
	return write, read, finish
}
