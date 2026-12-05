package authority

import (
	"errors"
	"testing"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

func TestCompareWholeLeaderWindowBindsSeedHistoryAndTree(t *testing.T) {
	base := ProductInitializationTransitionCapture{
		Product: ProductInitializationEffectsCapture{
			Capture: ProductInitializationCapture{
				Owner:   ProductInitializationOwner{NodeID: "leader", Term: 7, Activation: 3},
				Binding: ProductInitializationCaptureBinding{TargetDigest: "target"},
				Durable: HashiCorpDurableStateVerification{Native: HashiCorpNativeStateVerification{Application: HashiCorpApplicationCut{ClusterID: "cluster", NodeID: "leader", Last: 4}}},
			},
			TailEntries: 2,
			TailSHA256:  "tail",
		},
		SeedHistory: HashiCorpSeedHistory{Version: HashiCorpSeedHistoryVerificationVersion, SeedID: "seed", Through: 4, ThroughTerm: 7, LogsSHA256: "logs-a"},
		SeedTree:    hashicorpraft.DurableSnapshotTree{Version: 1, ID: "seed", Files: 2, Bytes: 10, SHA256: "tree-a"},
	}
	for _, test := range []struct {
		name string
		edit func(*ProductInitializationTransitionCapture)
	}{
		{name: "seed command", edit: func(v *ProductInitializationTransitionCapture) { v.SeedHistory.Commands++ }},
		{name: "seed tree", edit: func(v *ProductInitializationTransitionCapture) { v.SeedTree.SHA256 = "tree-b" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			other := base
			test.edit(&other)
			if err := compareWholeLeaderWindow(base, other); !errors.Is(err, ErrNotReady) {
				t.Fatalf("changed %s accepted: %v", test.name, err)
			}
		})
	}
	if err := compareWholeLeaderWindow(base, base); err != nil {
		t.Fatalf("identical leader windows rejected: %v", err)
	}
	barrier := base
	barrier.SeedHistory.Through++
	barrier.SeedHistory.LogCount++
	barrier.SeedHistory.Barriers++
	barrier.SeedHistory.LogsSHA256 = "logs-b"
	if err := compareWholeLeaderWindow(base, barrier); err != nil {
		t.Fatalf("barrier-only leader window advance rejected: %v", err)
	}
	badBarrier := barrier
	badBarrier.SeedHistory.Through++
	badBarrier.SeedHistory.LogCount++
	badBarrier.SeedHistory.Barriers++
	badBarrier.SeedHistory.Commands++
	if err := compareWholeLeaderWindow(base, badBarrier); !errors.Is(err, ErrNotReady) {
		t.Fatalf("barrier plus command accepted: %v", err)
	}
}
