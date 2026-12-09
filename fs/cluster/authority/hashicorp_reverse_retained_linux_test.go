//go:build linux

package authority

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/raft"
)

// TestHashiCorpReverseRetainedTargetCut runs the offline reverse genesis
// against a real retained HashiCorp target Authority export. It is opt-in
// because the artifact lives outside the repository. It proves journal replay
// to the exact target cut with empty native domains; it does not prove Data
// object readback, serving, cross-host or power loss.
func TestHashiCorpReverseRetainedTargetCut(t *testing.T) {
	path := os.Getenv("COMPACTFS_REVERSE_TARGET_DB")
	if path == "" {
		t.Skip("set COMPACTFS_REVERSE_TARGET_DB to a stopped HashiCorp target authority.db")
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cut, err := InspectHashiCorpReverseCut(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if cut.EntryCount != cut.Last || cut.Last == 0 {
		t.Fatalf("retained cut is incomplete: %+v", cut)
	}
	destination := filepath.Join(t.TempDir(), "reverse-retained")
	manifest, err := PrepareHashiCorpWeightedGenesis(bytes.NewReader(body), destination, HashiCorpWeightedGenesisOptions{
		NodeID: "reverse-a", PeerNodeID: "raft:reverse-a", Incarnation: "reverse-retained-generation",
		Epoch: cut.SourceEpoch + 1, RaftClusterID: "reverse-retained-group",
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Cut.HeadHash != cut.HeadHash || manifest.Cut.Applied != cut.Applied {
		t.Fatalf("reverse manifest changed the retained cut: %+v", manifest.Cut)
	}
	a, err := Open(Config{
		Directory: destination, ClusterID: cut.ClusterID, NodeID: "reverse-a", PeerNodeID: "raft:reverse-a",
		Epoch: cut.SourceEpoch + 1, Incarnation: "reverse-retained-generation", Role: Follower, Weighted: true,
		Engine: EngineWeightedRaft, EngineVersion: EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	domains := []string{"namespace", "placement", "writer-lease"}
	markers := make(map[string]*atomic.Uint64, len(domains))
	counts := make(map[string]uint64, len(domains))
	for _, domain := range domains {
		domain := domain
		marker := &atomic.Uint64{}
		markers[domain] = marker
		if err := a.Register(domain, func(_ context.Context, sequence uint64, _ []byte) error {
			counts[domain] = sequence
			marker.Store(sequence)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := a.RegisterWatermark(domain, func(context.Context) (uint64, error) { return marker.Load(), nil }); err != nil {
			t.Fatal(err)
		}
	}
	raftConfig := raft.Config{Directory: filepath.Join(destination, "raft"), ClusterID: "reverse-retained-group", NodeID: "reverse-a"}
	if err := a.StartWeightedRaft(context.Background(), raftConfig, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	for {
		if err := a.Check(ctx); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("retained reverse authority did not activate: %+v", a.Status())
		}
		time.Sleep(10 * time.Millisecond)
	}
	status := a.Status()
	if status.Applied != cut.Applied {
		t.Fatalf("retained reverse replay cut=%d, want %d", status.Applied, cut.Applied)
	}
	for domain, applied := range cut.DomainApplied {
		if status.DomainApplied[domain] != applied {
			t.Fatalf("retained domain %s watermark=%d, want %d", domain, status.DomainApplied[domain], applied)
		}
	}
	t.Logf("retained reverse cut applied=%d domains=%v entry_count=%d head=%s", cut.Applied, cut.DomainApplied, cut.EntryCount, cut.HeadHash)
}
