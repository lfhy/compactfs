package backup

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	bolt "go.etcd.io/bbolt"
)

type localPeer struct{ target *clustermeta.Authority }

func (p *localPeer) Call(ctx context.Context, r clustermeta.Request) (clustermeta.Response, error) {
	return p.target.Exchange(ctx, r)
}

type backupFixture struct {
	authority [2]*clustermeta.Authority
	index     [2]*clusterstore.Store
	base      [2]*meta.BoltEngine
	storage   *core.FileSystem
	data      *clusterdata.Client
	members   []clusterstore.Member
	objects   []*backend.Local
	archives  *backend.Local
	store     Store
	source    CaptureConfig
	root      string
	file      core.DataFile
	want      []byte
}

func newBackupFixture(t *testing.T) *backupFixture {
	t.Helper()
	ctx := context.Background()
	f := &backupFixture{root: t.TempDir()}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{VerifyReceipt: func(r clusterdata.Receipt) error {
		if r.Signature != "durable:"+r.NodeID {
			return errors.New("bad receipt")
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	f.data = client
	t.Cleanup(client.Close)
	for i := range 3 {
		id, inc := fmt.Sprintf("data-%d", i), fmt.Sprintf("disk-%d", i)
		objects, err := backend.NewLocal(filepath.Join(f.root, id))
		if err != nil {
			t.Fatal(err)
		}
		server, err := clusterdata.NewServer(clusterdata.ServerConfig{NodeID: id, StorageIncarnation: inc, Backend: objects, StagingDir: filepath.Join(f.root, id+"-staging"), Authorize: func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error { return nil }, SignReceipt: func(r clusterdata.Receipt) (string, error) { return "durable:" + r.NodeID, nil }})
		if err != nil {
			t.Fatal(err)
		}
		httpServer := httptest.NewServer(server)
		t.Cleanup(httpServer.Close)
		f.objects = append(f.objects, objects)
		f.members = append(f.members, clusterstore.Member{NodeID: id, StorageIncarnation: inc, Endpoints: []string{httpServer.URL}, Healthy: true})
	}
	peers := [2]*localPeer{{}, {}}
	for i := range 2 {
		role := clustermeta.Leader
		if i == 1 {
			role = clustermeta.Follower
		}
		a, err := clustermeta.Open(clustermeta.Config{Directory: filepath.Join(f.root, fmt.Sprintf("authority-%d", i)), ClusterID: "backup-cluster", NodeID: fmt.Sprintf("meta-%d", i), PeerNodeID: fmt.Sprintf("meta-%d", 1-i), Incarnation: "original-incarnation", Epoch: 1, Role: role, Peer: peers[i]})
		if err != nil {
			t.Fatal(err)
		}
		f.authority[i] = a
		t.Cleanup(func() { _ = a.Close() })
		f.base[i], err = meta.OpenBolt(filepath.Join(f.root, fmt.Sprintf("namespace-%d.db", i)), meta.BoltOptions{})
		if err != nil {
			t.Fatal(err)
		}
		f.index[i], err = clusterstore.Open(clusterstore.Config{Path: filepath.Join(f.root, fmt.Sprintf("placement-%d.db", i)), Client: client, Nodes: func() []clusterstore.Member { return f.members }})
		if err != nil {
			t.Fatal(err)
		}
		index := f.index[i]
		t.Cleanup(func() { _ = index.Close() })
		if err := a.Register("placement", index.Apply); err != nil {
			t.Fatal(err)
		}
	}
	peers[0].target, peers[1].target = f.authority[1], f.authority[0]
	engines := [2]*replica.Engine{}
	for i := range 2 {
		engines[i], err = replica.NewEngine(f.base[i], f.authority[i], "namespace")
		if err != nil {
			t.Fatal(err)
		}
		e := engines[i]
		t.Cleanup(func() { _ = e.Close() })
		a := f.authority[i]
		f.index[i].SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
			_, err := a.Transact(ctx, "placement", prepare)
			return err
		})
	}
	if err := f.authority[1].Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.authority[0].Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.authority[0].Activate(ctx, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ns, err := meta.OpenNamespace(ctx, engines[0])
	if err != nil {
		t.Fatal(err)
	}
	f.storage, err = core.New(core.Config{Namespace: ns, Chunks: &chunk.Store{Backend: f.index[0], Codec: codec.Raw{}}, ChunkSize: 64 << 10, Workers: 2, Read: &core.ReadConfig{Workers: 2}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.storage.Close() })
	f.file, err = f.storage.CreateData(ctx, 1, "snapshot-data", 0)
	if err != nil {
		t.Fatal(err)
	}
	f.want = bytes.Repeat([]byte("durable backup payload"), 3333)
	if _, err := f.file.WriteAt(ctx, f.want, 0); err != nil {
		t.Fatal(err)
	}
	if err := f.file.Sync(ctx, true); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.file.Close(ctx) })
	f.archives, err = backend.NewLocal(filepath.Join(f.root, "independent-backups"))
	if err != nil {
		t.Fatal(err)
	}
	f.source = CaptureConfig{Authority: f.authority[0], Namespace: engines[0], Placement: f.index[0], VolumeID: f.storage.VolumeID(), Format: f.storage.Format()}
	f.store = Store{Backend: f.archives, ClusterID: "backup-cluster", VolumeID: f.storage.VolumeID(), Retention: 2}
	return f
}

func (f *backupFixture) verify(ctx context.Context, root ObjectRoot) error {
	var unavailable error
	for _, replica := range root.Record.Replicas {
		for _, member := range f.members {
			if member.NodeID != replica.NodeID || member.StorageIncarnation != replica.StorageIncarnation {
				continue
			}
			_, err := f.data.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, clusterdata.Transfer{Descriptor: root.Record.Descriptor, NodeID: member.NodeID, StorageIncarnation: member.StorageIncarnation})
			if err == nil {
				return nil
			}
			unavailable = errors.Join(unavailable, err)
		}
	}
	if unavailable == nil {
		unavailable = errors.New("no matching replica")
	}
	return unavailable
}

func restoreOptions(f *backupFixture) RestoreOptions {
	return RestoreOptions{Authority: clustermeta.RestoreOptions{NodeID: "restored-leader", PeerNodeID: "restored-follower", Role: clustermeta.Leader}, VerifyObject: f.verify}
}

func TestCoordinatedBackupIndependentDiscoveryAndOfflineRestore(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if info.Manifest.Header.Sequence == 0 || len(info.Manifest.Objects) == 0 {
		t.Fatal("checkpoint omitted the authority head or object roots")
	}
	// Remove both online database pathnames; recovery must use only the
	// independent backup manifest and its embedded placement roots.
	for _, name := range []string{"namespace-0.db", "placement-0.db"} {
		if err := os.Rename(filepath.Join(f.root, name), filepath.Join(f.root, name+".lost")); err != nil {
			t.Fatal(err)
		}
	}
	discovery := Store{Backend: f.archives}
	found, err := discovery.List(ctx)
	if err != nil || len(found) != 1 || found[0].Key != info.Key {
		t.Fatalf("independent discovery: count=%d err=%v", len(found), err)
	}
	destination := filepath.Join(f.root, "restored")
	restored, err := discovery.Restore(ctx, info.Key, destination, restoreOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	if restored.Header.Incarnation == info.Manifest.Header.Incarnation || restored.Header.Epoch <= info.Manifest.Header.Epoch || restored.Authority.Ready || restored.Authority.Active || !restored.ActivationNeeded {
		t.Fatal("restoration reused credentials or prematurely activated the authority")
	}
	inspection, err := meta.InspectBoltFile(ctx, filepath.Join(destination, "namespace.db"))
	if err != nil || inspection.VolumeID != f.storage.VolumeID() || inspection.StagedChunks != 0 {
		t.Fatalf("restored namespace: %+v %v", inspection, err)
	}
	placement, err := clusterstore.CheckSnapshot(ctx, filepath.Join(destination, "placement.db"), clusterstore.SnapshotLimits{})
	if err != nil || placement.AppliedSequence != info.Manifest.Header.DomainApplied["placement"] {
		t.Fatalf("restored placement: %+v %v", placement, err)
	}
	if _, err := discovery.Restore(ctx, info.Key, destination, restoreOptions(f)); err == nil {
		t.Fatal("restore overwrote an existing destination")
	}
	if _, err := discovery.Load(ctx, info.Key); err != nil {
		t.Fatalf("restore modified its source: %v", err)
	}
}

type failedUpload struct {
	backend.Backend
	calls atomic.Int32
}

func (b *failedUpload) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if b.calls.Add(1) == 3 {
		return errors.New("injected third-image upload failure")
	}
	return b.Backend.Put(ctx, key, r, size)
}

func TestIncompleteUploadIsInvisibleAndRetentionUsesStandaloneManifests(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	broken := f.store
	broken.Backend = &failedUpload{Backend: f.archives}
	if _, err := broken.Create(ctx, f.source); err == nil {
		t.Fatal("upload failure was ignored")
	}
	if infos, err := f.store.List(ctx); err != nil || len(infos) != 0 {
		t.Fatalf("incomplete backup was published: %d %v", len(infos), err)
	}
	for range 3 {
		if _, err := f.store.Create(ctx, f.source); err != nil {
			t.Fatal(err)
		}
	}
	if infos, err := f.store.List(ctx); err != nil || len(infos) != 2 {
		t.Fatalf("retention: count=%d err=%v", len(infos), err)
	}
}

func TestCheckpointRejectsMismatchedDatabaseWatermarks(t *testing.T) {
	f := newBackupFixture(t)
	bad := SourceFunc(func(ctx context.Context, dir string) (Checkpoint, error) {
		c, err := f.source.Capture(ctx, dir)
		if err != nil {
			return c, err
		}
		db, err := bolt.Open(c.PlacementPath, 0600, nil)
		if err != nil {
			return c, err
		}
		err = db.Update(func(tx *bolt.Tx) error {
			var marker [8]byte
			binary.BigEndian.PutUint64(marker[:], c.Header.DomainApplied["placement"]-1)
			return tx.Bucket([]byte("format")).Put([]byte("authority-sequence"), marker[:])
		})
		return c, errors.Join(err, db.Close())
	})
	if _, err := f.store.Create(context.Background(), bad); err == nil {
		t.Fatal("mismatched placement prefix was accepted")
	}
	if infos, err := f.store.List(context.Background()); err != nil || len(infos) != 0 {
		t.Fatalf("invalid checkpoint published: %v", err)
	}
}

func TestCheckpointRefusesUndrainedLocalRawReferences(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	_, err := f.storage.Namespace().Modify(ctx, f.file.Inode(), func(entry *meta.Entry) error {
		entry.Chunks[0].Codec = chunk.StagedCodec
		entry.Chunks[0].DataVolumeID, entry.Chunks[0].EncodedHash = "", ""
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Create(ctx, f.source); err == nil {
		t.Fatal("checkpoint published a local raw dependency without backend drain")
	}
	if infos, err := f.store.List(ctx); err != nil || len(infos) != 0 {
		t.Fatalf("rejected raw-dependent checkpoint was discoverable: %d %v", len(infos), err)
	}
}

func TestRestoreRejectsActualLossOfEveryDataReplica(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	dependency := info.Manifest.Objects[0]
	for _, objects := range f.objects {
		if err := objects.Delete(ctx, clusterdata.ObjectKey(dependency.Record.Descriptor)); err != nil {
			t.Fatal(err)
		}
	}
	destination := filepath.Join(f.root, "unrecoverable")
	if _, err := f.store.Restore(ctx, info.Key, destination, restoreOptions(f)); err == nil {
		t.Fatal("restore published namespace after every Data replica disappeared")
	}
	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed dependency validation published a recovery directory: %v", err)
	}
	if _, err := f.store.Load(ctx, info.Key); err != nil {
		t.Fatalf("failed recovery changed its manifest source: %v", err)
	}
}

func TestRestoreRejectsMissingDataAndCorruptedOrUnknownImages(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	options := restoreOptions(f)
	options.VerifyObject = func(context.Context, ObjectRoot) error { return errors.New("data unavailable") }
	destination := filepath.Join(f.root, "missing-data")
	if _, err := f.store.Restore(ctx, info.Key, destination, options); err == nil {
		t.Fatal("restore ignored a missing object")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed verification published a destination")
	}
	image := info.Manifest.Images[0]
	reader, err := f.archives.Get(ctx, image.Key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0xff
	if err := f.archives.Put(ctx, image.Key, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Restore(ctx, info.Key, filepath.Join(f.root, "corrupt-image"), restoreOptions(f)); err == nil {
		t.Fatal("corrupted image was accepted")
	}
	unknown := info.Manifest
	unknown.Version++
	encoded, _ := json.Marshal(unknown)
	key := filepath.ToSlash(filepath.Dir(info.Key)) + "/manifest-" + chunk.Hash(encoded) + ".json"
	if err := f.archives.Put(ctx, key, bytes.NewReader(encoded), int64(len(encoded))); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Restore(ctx, key, filepath.Join(f.root, "unknown-format"), restoreOptions(f)); err == nil {
		t.Fatal("unknown backup format was accepted")
	}
}
