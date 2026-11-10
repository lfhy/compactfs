package clustercli

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/fs/clusterstore"
	"github.com/lfhy/compactfs/utils/raft"
)

func waitGenesisAuthority(t *testing.T, a *cm.Authority) {
	t.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 4*time.Second)
	defer stop()
	for {
		if err := a.Check(ctx); err == nil {
			return
		}
		if ctx.Err() != nil {
			t.Fatal("genesis authority did not activate", a.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMetaRaftInitReplaysJournalAndRejectsMismatchedGeneration(t *testing.T) {
	roles := initializedCluster(t)
	identityPath := filepath.Join(roles, "meta.json")
	identity, err := cluster.LoadConfig(identityPath)
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	a, err := cm.Open(weightedAuthorityConfig(identity, directory))
	if err != nil {
		t.Fatal(err)
	}
	var applied atomic.Uint64
	if err = a.Register("namespace", func(_ context.Context, seq uint64, _ []byte) error { applied.Store(seq); return nil }); err != nil {
		t.Fatal(err)
	}
	if err = a.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return applied.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	raftConfig, closeTransport, err := weightedRuntimeConfig(identity, "/v1/control")
	if err != nil {
		t.Fatal(err)
	}
	raftConfig.Directory = filepath.Join(directory, "raft")
	if err = raft.Initialize(raftConfig); err != nil {
		t.Fatal(err)
	}
	if err = a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	defer closeTransport()
	waitGenesisAuthority(t, a)
	for _, payload := range []string{"first", "second"} {
		if _, err = a.Commit(context.Background(), "namespace", []byte(payload)); err != nil {
			t.Fatal(err)
		}
	}
	var image bytes.Buffer
	if err = a.ViewBarrier(context.Background(), func(cm.Status) error { return a.Export(&image) }); err != nil {
		t.Fatal(err)
	}
	expectedHead := a.Status().HeadHash
	if err = a.Close(); err != nil {
		t.Fatal(err)
	}
	journal := filepath.Join(t.TempDir(), "authority.db")
	if err = os.WriteFile(journal, image.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	outDir := filepath.Join(t.TempDir(), "new-group")
	command := &serverCommand{}
	if err = command.Init("raft-init", "--cluster-config", identityPath, "--journal", journal, "--out-dir", outDir); err != nil {
		t.Fatal(err)
	}
	if err = command.Run(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(outDir, "meta.json")
	next, err := cluster.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	resolveRaftBootstrap(&next, path)
	newDirectory := filepath.Join(t.TempDir(), "authority")
	if err = installWeightedBootstrap(next, newDirectory); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := cm.Open(weightedAuthorityConfig(next, newDirectory))
	if err != nil {
		t.Fatal(err)
	}
	defer rebuilt.Close()
	var sequence atomic.Uint64
	var actual []string
	if err = rebuilt.Register("namespace", func(_ context.Context, seq uint64, value []byte) error {
		actual = append(actual, string(value))
		sequence.Store(seq)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err = rebuilt.RegisterWatermark("namespace", func(context.Context) (uint64, error) { return sequence.Load(), nil }); err != nil {
		t.Fatal(err)
	}
	replay, closeReplay, err := weightedRuntimeConfig(next, "/v1/control")
	if err != nil {
		t.Fatal(err)
	}
	defer closeReplay()
	if err = rebuilt.StartWeightedRaft(context.Background(), replay, func(context.Context, cm.Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitGenesisAuthority(t, rebuilt)
	if !reflect.DeepEqual(actual, []string{"first", "second"}) || rebuilt.Status().Applied != 2 || rebuilt.Status().HeadHash != expectedHead {
		t.Fatal("CLI genesis omitted or changed original application commands", actual, rebuilt.Status())
	}
	identity.AuthEpoch++
	identity.Incarnation = "different-signing-generation"
	mismatched := filepath.Join(t.TempDir(), "wrong.json")
	if err = writeAuthHAJSON(mismatched, identity); err != nil {
		t.Fatal(err)
	}
	failedOut := filepath.Join(t.TempDir(), "unpublished")
	failure := &raftRecoveryBuilder{config: mismatched, outDir: failedOut, journal: journal}
	if err = failure.run("meta", "", &bytes.Buffer{}); err == nil {
		t.Fatal("journal from another signing generation accepted")
	}
	if _, err = os.Stat(failedOut); !os.IsNotExist(err) {
		t.Fatal("mismatched journal published partial new group", err)
	}
	if err = (&authRaftInitCommand{}).Init("--cluster-config", identityPath, "--out-dir", failedOut, "--journal", journal); err == nil {
		t.Fatal("Auth accepted Meta's application journal option")
	}
}

func TestRecoveryClusterConfigPreservesRaftPhysicalIdentity(t *testing.T) {
	directory := initializedCluster(t)
	source, err := cluster.LoadConfig(filepath.Join(directory, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	next, err := recoveryClusterConfig(source, []clusterstore.Member{{NodeID: "data-1"}, {NodeID: "data-2"}, {NodeID: "data-3"}}, "offline-journal", "offline-peer", "leader", "new-signing-generation", source.AuthEpoch+1)
	if err != nil {
		t.Fatal(err)
	}
	if next.AuthorityRole != "" || next.PeerReplicaID != "" || next.PeerServer != "" || next.ReplicaID != source.ReplicaID || next.ReplicaAccessKeyID != source.ReplicaAccessKeyID || !reflect.DeepEqual(next.Consensus, source.Consensus) || !reflect.DeepEqual(next.Identities, source.Identities) || next.AuthEpoch != source.AuthEpoch+1 || len(next.DataNodeIDs) != 3 {
		t.Fatal("offline paired journal identity leaked into Raft service credentials")
	}
}
