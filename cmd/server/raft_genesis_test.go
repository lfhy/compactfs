package server

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	authcli "github.com/lfhy/compactfs/cmd/auth"
	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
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
	a, err := cm.Open(clusterruntime.AuthorityConfig(identity, directory))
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
	raftConfig, closeTransport, err := clusterruntime.RuntimeConfig(identity, "/v1/control")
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
	command := &Command{}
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
	clusterruntime.ResolveBootstrap(&next, path)
	newDirectory := filepath.Join(t.TempDir(), "authority")
	if err = clusterruntime.InstallBootstrap(next, newDirectory); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := cm.Open(clusterruntime.AuthorityConfig(next, newDirectory))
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
	replay, closeReplay, err := clusterruntime.RuntimeConfig(next, "/v1/control")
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
	failure := &clusterruntime.RecoveryMaterials{ConfigPath: mismatched, OutDir: failedOut, Journal: journal}
	if err = failure.Build("meta", "", &bytes.Buffer{}); err == nil {
		t.Fatal("journal from another signing generation accepted")
	}
	if _, err = os.Stat(failedOut); !os.IsNotExist(err) {
		t.Fatal("mismatched journal published partial new group", err)
	}
	if err = authcli.New(conf.GatewayOptions{}).Init("raft-init", "--cluster-config", identityPath, "--out-dir", failedOut, "--journal", journal); err == nil {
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
