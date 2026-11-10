package backup

import (
	"bytes"
	"context"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/replica"
	"os"
	"path/filepath"
	"testing"

	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestSingleNamespaceRestorePreservesCurrentOtherNamespaces(t *testing.T) {
	ctx := context.Background()
	f := scopedBackupFixture(t)
	store := f.store
	store.VolumeID = ""
	backup, err := store.CreateNamespace(ctx, f.source, "a")
	if err != nil {
		t.Fatal(err)
	}
	if backup.Manifest.Version != SingleNamespaceVersion || len(backup.Manifest.Images) != 2 || backup.Manifest.Header.Scope == nil || backup.Manifest.Header.Scope.ID != "a" {
		t.Fatalf("selected backup shape %+v", backup.Manifest)
	}
	for _, root := range backup.Manifest.Objects {
		if root.Record.Descriptor.NamespaceID != "a" {
			t.Fatal("another namespace included in selected backup")
		}
	}
	// Mutate both target and other tenant after the backup. The restored target
	// must roll back, while the other tenant keeps the newer state.
	for _, id := range []string{"a", "b"} {
		scoped, err := meta.Scope(f.source.Namespace.(meta.Engine), id)
		if err != nil {
			t.Fatal(err)
		}
		namespace, err := meta.OpenNamespace(ctx, scoped)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = namespace.Create(ctx, 1, "newer-"+id, meta.KindFile, 0600, 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	currentDir := t.TempDir()
	current, err := f.source.Capture(ctx, currentDir)
	if err != nil {
		t.Fatal(err)
	}
	inspected, err := store.InspectCurrent(ctx, current.NamespacePath, current.PlacementPath, current.AuthorityPath)
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "restored")
	options := NamespaceRestoreOptions{Current: inspected, Authority: restoreOptions(f).Authority, VerifyObject: f.verify}
	restored, err := store.RestoreNamespace(ctx, backup.Key, destination, options)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Authority.Ready || restored.Authority.Active || restored.Header.Sequence <= current.Header.Sequence || restored.Header.Epoch <= current.Header.Epoch || len(restored.Header.Namespaces) != 3 {
		t.Fatalf("unsafe restored authority %+v", restored)
	}
	db, err := meta.OpenBolt(filepath.Join(destination, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, id := range []string{"a", "b"} {
		scope, err := meta.Scope(db, id)
		if err != nil {
			t.Fatal(err)
		}
		namespace, err := meta.OpenNamespace(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		_, lookup := namespace.Lookup(1, "newer-"+id)
		if id == "a" && lookup == nil {
			t.Fatal("target namespace was not restored")
		}
		if id == "b" && lookup != nil {
			t.Fatal("another tenant rolled back", lookup)
		}
		if _, err = namespace.Lookup(1, "snapshot-data"); err != nil {
			t.Fatal("restored stable inode missing", err)
		}
	}
	// Native image bytes for the untouched namespace (including extension data)
	// must match the current checkpoint exactly.
	oldOther, newOther := filepath.Join(t.TempDir(), "old-b.db"), filepath.Join(t.TempDir(), "new-b.db")
	if _, err = meta.ExportNamespaceImage(ctx, current.NamespacePath, "b", oldOther); err != nil {
		t.Fatal(err)
	}
	// ExportNamespaceImage opens an immutable/offline source, so release writer.
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = meta.ExportNamespaceImage(ctx, filepath.Join(destination, "namespace.db"), "b", newOther); err != nil {
		t.Fatal(err)
	}
	oldBytes, _ := os.ReadFile(oldOther)
	newBytes, _ := os.ReadFile(newOther)
	if !bytes.Equal(oldBytes, newBytes) {
		t.Fatal("untouched namespace logical image changed")
	}
	// A new empty standby must rebuild from the old global prefix plus the
	// selective suffix. Merely clearing markers or replacing an old whole DB
	// would lose the other tenant here.
	leaderConfig := clustermeta.Config{Directory: filepath.Join(destination, "authority"), ClusterID: restored.Header.ClusterID, NodeID: restored.Authority.NodeID, PeerNodeID: restored.Authority.PeerNodeID, Epoch: restored.Header.Epoch, Incarnation: restored.Header.Incarnation, Role: clustermeta.Leader}
	leader, err := clustermeta.Open(leaderConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer leader.Close()
	leaderBase, err := meta.OpenBolt(filepath.Join(destination, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	leaderEngine, err := replica.NewEngine(leaderBase, leader, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	defer leaderEngine.Close()
	leaderIndex, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(destination, "placement.db"), Client: f.data, Nodes: func() []clusterstore.Member { return f.members }})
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
	freshRoot := t.TempDir()
	followerConfig := leaderConfig
	followerConfig.Directory = filepath.Join(freshRoot, "authority")
	followerConfig.NodeID, followerConfig.PeerNodeID = followerConfig.PeerNodeID, followerConfig.NodeID
	followerConfig.Role = clustermeta.Follower
	followerConfig.Peer = &localPeer{target: leader}
	follower, err := clustermeta.Open(followerConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	freshBase, err := meta.OpenBolt(filepath.Join(freshRoot, "namespace.db"), meta.BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	freshEngine, err := replica.NewEngine(freshBase, follower, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	defer freshEngine.Close()
	freshIndex, err := clusterstore.Open(clusterstore.Config{Path: filepath.Join(freshRoot, "placement.db"), Client: f.data, Nodes: func() []clusterstore.Member { return f.members }})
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
	for _, id := range []string{"a", "b"} {
		view, _ := meta.Scope(freshBase, id)
		namespace, err := meta.OpenNamespace(ctx, view)
		if err != nil {
			t.Fatal(err)
		}
		_, err = namespace.Lookup(1, "newer-"+id)
		if id == "a" && err == nil || id == "b" && err != nil {
			entries, _ := namespace.ReadDirPage(ctx, 1, "", 100)
			t.Fatalf("fresh standby tenant %s state mismatch %v entries=%+v source=%+v restored=%+v follower=%+v", id, err, entries, f.authority[0].Status(), restored.Authority, follower.Status())
		}
	}
	if _, err = store.Restore(ctx, backup.Key, filepath.Join(t.TempDir(), "wrong"), restoreOptions(f)); err == nil {
		t.Fatal("full restore accepted single namespace archive")
	}
	options.MaxMutationBytes = 1024
	bounded := filepath.Join(t.TempDir(), "bounded")
	if _, err = store.RestoreNamespace(ctx, backup.Key, bounded, options); err == nil {
		t.Fatal("restore ignored mutation memory bound")
	}
	if _, err = os.Stat(bounded); !os.IsNotExist(err) {
		t.Fatal("failed restore published a directory", err)
	}
	if err = leaderIndex.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = clusterstore.CheckSnapshot(ctx, filepath.Join(destination, "placement.db"), clusterstore.SnapshotLimits{}); err != nil {
		t.Fatal(err)
	}
}
