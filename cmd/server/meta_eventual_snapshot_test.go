package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"github.com/lfhy/compactfs/fs/replica"
)

func TestMetadataSnapshotCaptureDrainsAllNamespacesAndReleasesStorage(t *testing.T) {
	f := newMetadataSnapshotFixture(t, true, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for id, filesystem := range f.filesystems {
		file, err := filesystem.CreateData(ctx, 1, "payload", 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close(context.Background()) })
		for _, data := range [][]byte{bytes.Repeat([]byte(id+"initial"), 100), []byte("later journal delta")} {
			if _, err := file.WriteAt(ctx, data, 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := filesystem.SetXattr(ctx, file.Inode(), "user.opaque", []byte{0, 255, 1}, 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Sync(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	capture := f.capture(t, meta.MutationSnapshotLimits{})
	image, err := capture.Capture(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer image.Reader.Close()
	position, err := f.home.Position(ctx)
	if err != nil || image.Info.Sequence != position.Sequence {
		t.Fatalf("not one Home sequence: info=%+v position=%+v err=%v", image.Info, position, err)
	}
	want := make(map[string]meta.Snapshot)
	for id, filesystem := range f.filesystems {
		ns := filesystem.Namespace()
		if _, active, err := ns.Store().ActiveHistoryJournal(ctx); err != nil || active {
			t.Fatalf("scope %q still depends on local journal: active=%t err=%v", id, active, err)
		}
		want[id] = ns.Snapshot()
		versions, err := filesystem.HistoryVersions(ctx, meta.HistoryQuery{Path: "/payload", Limit: 100})
		if err != nil || len(versions) < 2 {
			t.Fatalf("scope %q history was not packed: versions=%d err=%v", id, len(versions), err)
		}
	}
	// A retained network reader owns only the spool. Maintenance, file-service
	// publication and new Home commits must all make progress before it closes.
	if !f.services.roots.serial.TryLock() {
		t.Fatal("snapshot reader retained maintenance serial")
	}
	f.services.roots.serial.Unlock()
	if err := f.services.Files.Quiesce(ctx, func() error {
		_, err := f.filesystems[""].Create(ctx, 1, "after-capture", meta.KindFile, 0o600, 0, 0)
		return err
	}); err != nil {
		t.Fatal("reader retained file/Home gates:", err)
	}
	options := meta.Options{Path: filepath.Join(t.TempDir(), "installed"), Engine: meta.EngineNative}
	installed, err := meta.InstallMutationSnapshot(ctx, image.Reader, f.config, options, meta.MutationSnapshotLimits{})
	if err != nil || !installed.Published || !installed.Durable || installed.Info != image.Info {
		t.Fatalf("install: %+v err=%v", installed, err)
	}
	base, err := meta.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	for id, snapshot := range want {
		scope, err := meta.Scope(base, id)
		if err != nil {
			t.Fatal(err)
		}
		ns, err := meta.OpenNamespace(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(ns.Snapshot(), snapshot) {
			t.Fatalf("scope %q differs from its captured image", id)
		}
	}
}

func TestMetadataSnapshotCaptureSingleSpoolAndCanceledWaiter(t *testing.T) {
	f := newMetadataSnapshotFixture(t, false, nil)
	capture := f.capture(t, meta.MutationSnapshotLimits{})
	first, err := capture.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Reader.Close()
	entries, err := os.ReadDir(capture.dir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("spool is not a single image: entries=%d err=%v", len(entries), err)
	}
	for path, mode := range map[string]os.FileMode{capture.dir: 0o700, filepath.Join(capture.dir, entries[0].Name()): 0o600} {
		stat, err := os.Stat(path)
		if err != nil || stat.Mode().Perm() != mode {
			t.Fatalf("private permissions for %s: %v err=%v", path, stat, err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		image, err := capture.Capture(ctx)
		if image != nil {
			_ = image.Reader.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("second peer obtained another spool: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	if err := awaitMetadataSnapshotResult(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("waiting capture ignored cancellation: %v", err)
	}
	if err := first.Reader.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := capture.Capture(context.Background())
	if err != nil {
		t.Fatal("reader close did not release aggregate capacity:", err)
	}
	if err := second.Reader.Close(); err != nil {
		t.Fatal(err)
	}
	entries, err = os.ReadDir(capture.dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("closed leases left files: %v err=%v", entries, err)
	}
}

func TestMetadataSnapshotStopCancelsAndJoinsQuiesce(t *testing.T) {
	entered := make(chan struct{})
	var blocked atomic.Bool
	f := newMetadataSnapshotFixture(t, false, func(id string, fs *core.FileSystem) core.Access {
		if id != "" {
			return fs
		}
		return &metadataSnapshotSyncAccess{Access: fs, sync: func(ctx context.Context) error {
			if blocked.CompareAndSwap(false, true) {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			}
			return fs.SyncMetadata(ctx)
		}}
	})
	capture := f.capture(t, meta.MutationSnapshotLimits{})
	done := make(chan error, 1)
	go func() { _, err := capture.Capture(context.Background()); done <- err }()
	awaitMetadataSnapshotSignal(t, entered)
	capture.StopCaptures()
	if err := awaitMetadataSnapshotResult(t, done); !errors.Is(err, context.Canceled) && !errors.Is(err, replica.ErrEventualClosed) {
		t.Fatalf("active capture was not canceled: %v", err)
	}
	if _, err := capture.Capture(context.Background()); !errors.Is(err, replica.ErrEventualClosed) {
		t.Fatalf("StopCaptures did not seal admission: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := f.services.Files.Quiesce(ctx, func() error { return nil }); err != nil {
		t.Fatal("StopCaptures returned before releasing file gates:", err)
	}
	entries, err := os.ReadDir(capture.dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("canceled capture left a partial file: %v err=%v", entries, err)
	}
}

func TestMetadataSnapshotStopPreservesIssuedReaderAndCancelsWaiter(t *testing.T) {
	f := newMetadataSnapshotFixture(t, false, nil)
	capture := f.capture(t, meta.MutationSnapshotLimits{})
	image, err := capture.Capture(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		next, err := capture.Capture(context.Background())
		if next != nil {
			_ = next.Reader.Close()
		}
		done <- err
	}()
	capture.StopCaptures()
	if err := awaitMetadataSnapshotResult(t, done); !errors.Is(err, replica.ErrEventualClosed) && !errors.Is(err, context.Canceled) {
		t.Fatalf("StopCaptures did not cancel waiting peer: %v", err)
	}
	data, err := io.ReadAll(image.Reader)
	if err != nil || uint64(len(data)) != image.Info.Bytes || !bytes.HasPrefix(data, []byte("CPFSMSNP")) {
		t.Fatalf("StopCaptures invalidated issued reader: bytes=%d err=%v", len(data), err)
	}
	dir := capture.dir
	if err := capture.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := image.Reader.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("Close left issued file open: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Close left spool directory: %v", err)
	}
	if err := image.Reader.Close(); err != nil {
		t.Fatal("reader close was not idempotent:", err)
	}
	if _, err := f.filesystems[""].Create(context.Background(), 1, "owner-still-open", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal("capture owner closed borrowed Home/core:", err)
	}
	if data, err := os.ReadFile(f.sentinel); err != nil || string(data) != "unrelated sibling" {
		t.Fatalf("cleanup touched unrelated path: %q err=%v", data, err)
	}
}

func TestMetadataSnapshotCaptureLimitFailureCleansAndDoesNotPoisonHome(t *testing.T) {
	f := newMetadataSnapshotFixture(t, false, nil)
	capture := f.capture(t, meta.MutationSnapshotLimits{MaxBytes: 64})
	if _, err := capture.Capture(context.Background()); !errors.Is(err, meta.ErrMutationSnapshot) {
		t.Fatalf("snapshot byte limit was not enforced: %v", err)
	}
	entries, err := os.ReadDir(capture.dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed capture retained partial image: %v err=%v", entries, err)
	}
	if _, err := f.filesystems[""].Create(context.Background(), 1, "after-limit", meta.KindFile, 0o600, 0, 0); err != nil {
		t.Fatal("destination limit poisoned Home:", err)
	}
	// The failed capture relinquished the one-image reservation.
	capture.limits = meta.MutationSnapshotLimits{}
	image, err := capture.Capture(context.Background())
	if err != nil {
		t.Fatal("failed capture retained aggregate reservation:", err)
	}
	if err := image.Reader.Close(); err != nil {
		t.Fatal(err)
	}
}

type metadataSnapshotFixture struct {
	path        string
	sentinel    string
	home        *replica.HomeEngine
	config      meta.HomeConfig
	services    *namespaceServices
	filesystems map[string]*core.FileSystem
}

func newMetadataSnapshotFixture(t *testing.T, journal bool, wrap func(string, *core.FileSystem) core.Access) *metadataSnapshotFixture {
	t.Helper()
	root := t.TempDir()
	f := &metadataSnapshotFixture{path: filepath.Join(root, "home"), sentinel: filepath.Join(root, "unrelated"), config: meta.HomeConfig{Domain: "namespace", HomeIncarnation: "snapshot-generation", HomeEpoch: "snapshot-epoch"}, filesystems: make(map[string]*core.FileSystem)}
	if err := os.WriteFile(f.sentinel, []byte("unrelated sibling"), 0o600); err != nil {
		t.Fatal(err)
	}
	base, err := meta.Open(meta.Options{Path: f.path, Engine: meta.EngineNative})
	if err != nil {
		t.Fatal(err)
	}
	f.home, err = replica.NewHomeEngine(context.Background(), base, f.config)
	if err != nil {
		_ = base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.home.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := meta.EnsureNamespaces(context.Background(), f.home, map[string]string{"": "", "alpha": "scope-a", "beta": "scope-b"}); err != nil {
		t.Fatal(err)
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{ClusterID: "snapshot", Incarnation: "one", Nodes: map[string]cluster.NodeKeys{"meta": {TokenKey: "01234567890123456789012345678901", SecretKey: "11234567890123456789012345678901", ReceiptKey: "21234567890123456789012345678901"}}})
	if err != nil {
		t.Fatal(err)
	}
	children := make(map[string]*clusterfs.Server)
	for _, id := range []string{"scope-a", "scope-b", ""} {
		scope, err := meta.Scope(f.home, id)
		if err != nil {
			t.Fatal(err)
		}
		ns, err := meta.OpenNamespace(context.Background(), scope)
		if err != nil {
			t.Fatal(err)
		}
		config := core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}}, ChunkSize: 4096, Workers: 1, WriteQueue: 4, Read: &option.ReadConfig{}}
		if journal {
			raw, err := writer.Open(filepath.Join(root, "raw-"+id), 1<<20, f.path+id)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = raw.Close() })
			config.Staging, config.History = raw, &option.HistoryConfig{Mode: "journal"}
		}
		fs, err := core.New(config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := fs.Close(); err != nil {
				t.Error(err)
			}
		})
		f.filesystems[id] = fs
		var access core.Access = fs
		if wrap != nil {
			access = wrap(id, fs)
		}
		var routed map[string]*clusterfs.Server
		if id == "" {
			routed = children
		}
		server, err := clusterfs.NewServer(clusterfs.ServerConfig{NamespaceID: id, Namespaces: routed, FileSystem: access, Authority: authority, ClusterID: "snapshot", NodeID: "meta", Keys: map[string]cluster.Identity{"capture": {Principal: "capture", SecretAccessKey: "31234567890123456789012345678901", Roles: []string{"client"}}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = server.Close(context.Background()) })
		if id == "" {
			f.services = &namespaceServices{Files: server, roots: &clusterRoots{serial: &sync.Mutex{}}}
		} else {
			children[id] = server
		}
	}
	return f
}

func (f *metadataSnapshotFixture) capture(t *testing.T, limits meta.MutationSnapshotLimits) *metadataSnapshotCapture {
	t.Helper()
	capture, err := newMetadataSnapshotCapture(f.path, f.services, f.home, limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := capture.Close(); err != nil {
			t.Error(err)
		}
	})
	return capture
}

type metadataSnapshotSyncAccess struct {
	core.Access
	sync func(context.Context) error
}

func (f *metadataSnapshotSyncAccess) SyncMetadata(ctx context.Context) error { return f.sync(ctx) }

func awaitMetadataSnapshotResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot operation did not finish")
		return nil
	}
}

func awaitMetadataSnapshotSignal(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot operation did not enter expected boundary")
	}
}
