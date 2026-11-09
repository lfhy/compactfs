package clusterbackup

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/clusterdata"
	"github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/fs/clusterstore"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestFullRestoreFollowerWithOrphansRequiresLeaderClone(t *testing.T) {
	f := newBackupFixture(t)
	ctx := context.Background()
	options := restoreOptions(f)
	options.Authority.Role = clustermeta.Follower
	clean, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.store.Restore(ctx, clean.Key, filepath.Join(f.root, "clean-follower"), options); err != nil {
		t.Fatalf("clean follower restore changed: %v", err)
	}
	payload := []byte("unreferenced but durable before checkpoint")
	key, _ := chunk.Key(chunk.Hash(payload))
	if err = f.index[0].Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
		t.Fatal(err)
	}
	backup, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(f.root, "orphan-follower")
	if _, err = f.store.Restore(ctx, backup.Key, destination, options); err == nil || !strings.Contains(err.Error(), "clone") {
		t.Fatalf("orphan follower restore not rejected with repair path: %v", err)
	}
	if _, err = os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed follower restore published %v", err)
	}
}

// replayAndRewriteRestored proves that the copied native image and an empty
// standby replay converge before a new write of the collected object's hash.
// Data transfers use actual Local disks, exact STS, HMAC receipts and response
// proofs provided by collectFixtureOrphan, rather than an index-only assertion.
func replayAndRewriteRestored(t *testing.T, f *backupFixture, restored Restored, directory, key string, payload []byte) {
	t.Helper()
	ctx := context.Background()
	leaderConfig := clustermeta.Config{Directory: filepath.Join(directory, "authority"), ClusterID: restored.Header.ClusterID, NodeID: restored.Authority.NodeID, PeerNodeID: restored.Authority.PeerNodeID, Epoch: restored.Header.Epoch, Incarnation: restored.Header.Incarnation, Role: clustermeta.Leader}
	leader, err := clustermeta.Open(leaderConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	leaderBase, err := meta.OpenBolt(filepath.Join(directory, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	leaderEngine, err := meta.NewReplicatedEngine(leaderBase, leader, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	defer leaderEngine.Close()
	leaderIndex, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(directory, "placement.db"), Client: f.data, Nodes: func() []clusterstore.Member { return f.members }})
	if err != nil {
		t.Fatal(err)
	}
	defer leaderIndex.Close()
	if err = leader.Register("placement", leaderIndex.Apply); err != nil {
		t.Fatal(err)
	}
	if err = leader.RegisterWatermark("placement", leaderIndex.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	fresh := t.TempDir()
	followerConfig := leaderConfig
	followerConfig.Directory = filepath.Join(fresh, "authority")
	followerConfig.NodeID, followerConfig.PeerNodeID = followerConfig.PeerNodeID, followerConfig.NodeID
	followerConfig.Role = clustermeta.Follower
	followerConfig.Peer = &localPeer{target: leader}
	follower, err := clustermeta.Open(followerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	freshBase, err := meta.OpenBolt(filepath.Join(fresh, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	freshEngine, err := meta.NewReplicatedEngine(freshBase, follower, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	defer freshEngine.Close()
	freshIndex, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(fresh, "placement.db"), Client: f.data, Nodes: func() []clusterstore.Member { return f.members }})
	if err != nil {
		t.Fatal(err)
	}
	defer freshIndex.Close()
	if err = follower.Register("placement", freshIndex.Apply); err != nil {
		t.Fatal(err)
	}
	if err = follower.RegisterWatermark("placement", freshIndex.AppliedSequence); err != nil {
		t.Fatal(err)
	}
	if err = leader.SetPeer(&localPeer{target: follower}); err != nil {
		t.Fatal(err)
	}
	if err = follower.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = leader.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	for _, index := range []*clusterstore.Store{leaderIndex, freshIndex} {
		if _, err = index.Lookup(ctx, key); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("orphan returned after full WAL replay: %v", err)
		}
	}
	if leader.Status().Applied != restored.Header.Sequence || follower.Status().Applied != restored.Header.Sequence {
		t.Fatal("restore header did not name appended pruning suffix")
	}
	if err = leader.Activate(ctx, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	leaderIndex.SetCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]byte, error)) error {
		_, err := leader.Transact(ctx, "placement", prepare)
		return err
	})
	descriptor, err := clusterdata.NewDescriptor(chunk.Hash(payload), int64(len(payload)), "raw", payload)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := leaderIndex.Prepare(ctx, key, descriptor)
	if err != nil || plan.Existing {
		t.Fatalf("fresh same-hash write reused a collected entity: %+v/%v", plan, err)
	}
	var receipts []clusterdata.Receipt
	for _, replica := range plan.Record.Replicas {
		var member clusterstore.Member
		for _, candidate := range f.members {
			if candidate.NodeID == replica.NodeID {
				member = candidate
			}
		}
		tr := clusterdata.Transfer{Descriptor: descriptor, NodeID: replica.NodeID, StorageIncarnation: replica.StorageIncarnation, UploadID: plan.UploadID, AttemptID: plan.AttemptID}
		receipt, err := f.data.Put(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, tr, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		receipts = append(receipts, receipt)
	}
	if _, err = leaderIndex.Publish(ctx, plan, receipts); err != nil {
		t.Fatal(err)
	}
	for _, index := range []*clusterstore.Store{leaderIndex, freshIndex} {
		reader, err := index.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("rewritten same hash bytes differed: %x/%v", got, err)
		}
	}
	for _, objects := range f.objects {
		reader, err := objects.Get(ctx, clusterdata.ObjectKey(descriptor))
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(reader)
		reader.Close()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatal("RF3 acknowledgement lacked physical payload", err)
		}
	}
}
