package backup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

type restoredTestNode struct {
	base      *meta.BoltEngine
	authority *clustermeta.Authority
	engine    *replica.Engine
	index     *clusterstore.Store
}

func openRestoredTestNode(t *testing.T, f *backupFixture, restored Restored, directory string) *restoredTestNode {
	t.Helper()
	a := restored.Authority
	authority, err := clustermeta.Open(clustermeta.Config{Directory: filepath.Join(directory, "authority"), ClusterID: restored.Header.ClusterID, NodeID: a.NodeID, PeerNodeID: a.PeerNodeID, Epoch: a.Epoch, Incarnation: a.Incarnation, Role: a.Role})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authority.Close() })
	base, err := meta.OpenBolt(filepath.Join(directory, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := replica.NewEngine(base, authority, "namespace")
	if err != nil {
		base.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	index, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(directory, "placement.db"), Client: f.data, Nodes: func() []clusterstore.Member { return f.members }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	if err = authority.Register("placement", index.Apply); err != nil {
		t.Fatal(err)
	}
	if err = authority.RegisterWatermark("placement", index.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	index.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := authority.Transact(ctx, "placement", prepare)
		return err
	})
	return &restoredTestNode{base: base, authority: authority, engine: engine, index: index}
}

// Replication uses real authenticated WebSocket RPC between the independently
// restored native writers; native state verification still reads local DBs.
func connectRestoredRPCPair(t *testing.T, left, right *clustermeta.Authority) {
	t.Helper()
	secret := func(id string) string { return chunk.Hash([]byte("restored-replica-key:" + id)) }
	endpoint := func(authority *clustermeta.Authority) string {
		status := authority.Status()
		server, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: status.ClusterID, NodeID: status.NodeID, Keys: map[string]cluster.Identity{"replica": {Principal: status.PeerNodeID, Roles: []string{"meta"}, SecretAccessKey: secret(status.PeerNodeID)}}, Handler: authority.HandleRPC, PingInterval: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		listener := httptest.NewServer(server)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := server.Close(ctx); err != nil {
				t.Error(err)
			}
			listener.Close()
		})
		return listener.URL
	}
	leftURL, rightURL := endpoint(left), endpoint(right)
	for _, pair := range []struct {
		source, target *clustermeta.Authority
		endpoint       string
	}{{left, right, rightURL}, {right, left, leftURL}} {
		source, target := pair.source.Status(), pair.target.Status()
		peer, err := clustermeta.NewRPCPeer(pair.endpoint, cluster.RPCClientConfig{ClusterID: source.ClusterID, NodeID: target.NodeID, AccessKeyID: "replica", SecretAccessKey: secret(source.NodeID)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.Close() })
		if err := pair.source.SetPeer(peer); err != nil {
			t.Fatal(err)
		}
	}
}

func assertSameRestoredJournal(t *testing.T, left, right *clustermeta.Authority) {
	t.Helper()
	ctx := context.Background()
	a, b := left.Status(), right.Status()
	if a.Applied != b.Applied || a.Last != b.Last || a.Committed != b.Committed || a.HeadHash != b.HeadHash || !reflect.DeepEqual(a.DomainApplied, b.DomainApplied) {
		t.Fatalf("independent restore journals diverged: %+v / %+v", a, b)
	}
	for seq := uint64(1); seq <= a.Last; seq++ {
		request := clustermeta.Request{Operation: "fetch", ClusterID: a.ClusterID, Epoch: a.Epoch, Incarnation: a.Incarnation, NodeID: a.PeerNodeID, Sequence: seq}
		ar, err := left.Exchange(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		request.NodeID = b.PeerNodeID
		br, err := right.Exchange(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		if ar.Entry == nil || br.Entry == nil || !reflect.DeepEqual(*ar.Entry, *br.Entry) {
			t.Fatalf("entry %d payload/hash/decision differs: %+v / %+v", seq, ar.Entry, br.Entry)
		}
	}
}

func TestIndependentFollowerRestoreMatchesLeaderPruningSuffix(t *testing.T) {
	f := scopedBackupFixture(t)
	ctx := context.Background()
	orphans := map[string]string{}
	for _, id := range []string{"", "a", "b"} {
		scope, _ := f.index[0].Scope(id)
		payload := []byte("orphan in " + id)
		key, _ := chunk.Key(chunk.Hash(payload))
		if err := scope.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatal(err)
		}
		orphans[id] = key
	}
	backup, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	leaderOptions := restoreOptions(f)
	leaderOptions.Authority.Epoch = backup.Manifest.Header.Epoch + 1
	leaderOptions.Authority.Incarnation = "independent-pair-restore"
	followerOptions := leaderOptions
	followerOptions.Authority.NodeID, followerOptions.Authority.PeerNodeID = leaderOptions.Authority.PeerNodeID, leaderOptions.Authority.NodeID
	followerOptions.Authority.Role = clustermeta.Follower
	leaderDir, followerDir := filepath.Join(f.root, "restored-pair-leader"), filepath.Join(f.root, "restored-pair-follower")
	leaderResult, err := f.store.Restore(ctx, backup.Key, leaderDir, leaderOptions)
	if err != nil {
		t.Fatal(err)
	}
	followerResult, err := f.store.Restore(ctx, backup.Key, followerDir, followerOptions)
	if err != nil {
		t.Fatalf("independent follower restore: %v", err)
	}
	if !reflect.DeepEqual(leaderResult.Header, followerResult.Header) || leaderResult.Header.Sequence != backup.Manifest.Header.Sequence+uint64(len(orphans)) {
		t.Fatalf("suffix did not produce same checkpoint: %+v / %+v", leaderResult.Header, followerResult.Header)
	}
	if followerResult.Authority.Role != clustermeta.Follower || followerResult.Authority.NodeID != followerOptions.Authority.NodeID || followerResult.Authority.PeerNodeID != followerOptions.Authority.PeerNodeID || followerResult.Authority.Ready || followerResult.Authority.Active {
		t.Fatalf("follower inherited temporary leader admission: %+v", followerResult.Authority)
	}
	for _, name := range []string{"authority-follower", "authority-image.db"} {
		if _, err = os.Stat(filepath.Join(followerDir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("temporary clone artifact published: %s/%v", name, err)
		}
	}
	leader := openRestoredTestNode(t, f, leaderResult, leaderDir)
	follower := openRestoredTestNode(t, f, followerResult, followerDir)
	assertSameRestoredJournal(t, leader.authority, follower.authority)
	for _, node := range []*restoredTestNode{leader, follower} {
		for id, key := range orphans {
			scope, _ := node.index.Scope(id)
			if _, err = scope.Lookup(ctx, key); !errors.Is(err, backend.ErrNotFound) {
				t.Fatalf("namespace %q orphan returned in independent restore: %v", id, err)
			}
		}
	}
	ackCalled := false
	if err = follower.authority.Activate(ctx, func(context.Context, clustermeta.Status) error { ackCalled = true; return nil }); err == nil || ackCalled || follower.authority.Status().Active {
		t.Fatalf("restored follower activated: %v/%v", err, ackCalled)
	}
	connectRestoredRPCPair(t, leader.authority, follower.authority)
	if err = follower.authority.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = leader.authority.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = leader.authority.Activate(ctx, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ackCalled = false
	if err = follower.authority.Activate(ctx, func(context.Context, clustermeta.Status) error { ackCalled = true; return nil }); err == nil || ackCalled || follower.authority.Status().Active {
		t.Fatalf("ready follower acquired leadership: %v/%v", err, ackCalled)
	}
	if !leader.authority.Status().Active || follower.authority.Status().Active || !follower.authority.Status().Ready {
		t.Fatal("paired recovery did not preserve follower admission")
	}
	assertSameRestoredJournal(t, leader.authority, follower.authority)
	value := []byte("metadata after independent disaster recovery")
	if err = leader.engine.Update(ctx, func(tx meta.Tx) error { return tx.Put([]byte("restore-test"), []byte("value"), value) }); err != nil {
		t.Fatal(err)
	}
	if err = follower.engine.View(ctx, func(meta.ReadTx) error { return nil }); !errors.Is(err, clustermeta.ErrNotLeader) {
		t.Fatalf("follower exposed client reads: %v", err)
	}
	if err = follower.base.View(ctx, func(tx meta.ReadTx) error {
		got, err := tx.Get([]byte("restore-test"), []byte("value"))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, value) {
			return errors.New("post-restore namespace mutation was not replicated")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	payload := []byte("RF3 write after paired independent restores")
	key, _ := chunk.Key(chunk.Hash(payload))
	if err = leader.index.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	for _, node := range []*restoredTestNode{leader, follower} {
		reader, err := node.index.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("post-restore RF3 bytes changed: %x/%v", got, err)
		}
	}
	if follower.authority.Status().Active {
		t.Fatal("follower became active after replica publication")
	}
	assertSameRestoredJournal(t, leader.authority, follower.authority)
}

func TestFollowerRestoreUnknownManifestFieldsDoNotPublish(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	payload := []byte("orphan for follower failure path")
	key, _ := chunk.Key(chunk.Hash(payload))
	if err := f.index[0].Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	info, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(info.Manifest)
	var unknown map[string]json.RawMessage
	if err = json.Unmarshal(raw, &unknown); err != nil {
		t.Fatal(err)
	}
	unknown["future_field"] = json.RawMessage(`{"unsupported":true}`)
	raw, _ = json.Marshal(unknown)
	badKey := path.Join(path.Dir(info.Key), "manifest-"+chunk.Hash(raw)+".json")
	if err = f.archives.Put(ctx, badKey, bytes.NewReader(raw), int64(len(raw))); err != nil {
		t.Fatal(err)
	}
	options := restoreOptions(f)
	options.Authority.Role = clustermeta.Follower
	destination := filepath.Join(f.root, "unknown-follower")
	if _, err = f.store.Restore(ctx, badKey, destination, options); err == nil {
		t.Fatal("unknown manifest field accepted")
	}
	if _, err = os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid follower manifest published: %v", err)
	}
	entries, err := os.ReadDir(f.root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".compactfs-cluster-restore-") {
			t.Fatal("failed follower restore leaked private staging directory")
		}
	}
}

func TestFollowerCloneFailureKeepsOwnStagedAuthority(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	payload := []byte("orphan requiring offline suffix")
	key, _ := chunk.Key(chunk.Hash(payload))
	if err := f.index[0].Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	backup, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(f.root, "clone-source-leader")
	restored, err := f.store.Restore(ctx, backup.Key, directory, restoreOptions(f))
	if err != nil {
		t.Fatal(err)
	}
	leader := openRestoredTestNode(t, f, restored, directory)
	image := filepath.Join(t.TempDir(), "leader.db")
	file, err := os.Create(image)
	if err != nil {
		t.Fatal(err)
	}
	err = errors.Join(leader.authority.Export(file), file.Close())
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []string{"cancel", "generation"} {
		t.Run(failure, func(t *testing.T) {
			staging := t.TempDir()
			old := filepath.Join(staging, "authority")
			if err := os.Mkdir(old, 0700); err != nil {
				t.Fatal(err)
			}
			sentinel := filepath.Join(old, "owned-staged-authority")
			if err := os.WriteFile(sentinel, []byte("keep"), 0600); err != nil {
				t.Fatal(err)
			}
			target := clustermeta.RestoreOptions{NodeID: restored.Authority.PeerNodeID, PeerNodeID: restored.Authority.NodeID, Epoch: restored.Header.Epoch, Incarnation: restored.Header.Incarnation, Role: clustermeta.Follower}
			callCtx := ctx
			if failure == "cancel" {
				var cancel context.CancelFunc
				callCtx, cancel = context.WithCancel(ctx)
				cancel()
			} else {
				target.Epoch++
			}
			if _, err := cloneRestoredFollower(callCtx, staging, image, target); err == nil {
				t.Fatal("invalid clone accepted")
			}
			got, err := os.ReadFile(sentinel)
			if err != nil || string(got) != "keep" {
				t.Fatalf("failed clone removed staged source: %s/%v", got, err)
			}
			if _, err = os.Stat(filepath.Join(staging, "authority-follower")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed clone leaked destination: %v", err)
			}
		})
	}
}
