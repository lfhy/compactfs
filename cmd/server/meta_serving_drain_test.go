package server

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// beginMetaServingDrain must sample a real Files barrier and backend flush,
// persist that callback-scoped proof with the Authority cut, and make the same
// generation admission refuse every subsequent commit until the exact End.
func TestBeginMetaServingDrainSamplesBarrierAndClosesGenerationAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	a := openFreezeTestAuthority(t)
	root := t.TempDir()
	storage, err := core.New(core.Config{
		Metadata:  &meta.Options{Path: filepath.Join(root, "meta.db"), Engine: meta.EngineBolt},
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		ChunkSize: 64 << 10, Workers: 1, WriteQueue: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = storage.Close() })
	tickets, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: "freeze-cluster", Incarnation: "serving-drain-inc",
		Nodes: map[string]cluster.NodeKeys{"meta-1": {
			TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	service, err := clusterfs.NewServer(clusterfs.ServerConfig{
		// Files uses the stable gateway identity; the Authority drain record
		// names the voting member. The product must bind those two namespaces
		// without requiring them to be byte-equal.
		FileSystem: storage, Authority: tickets, ClusterID: "freeze-cluster", NodeID: "meta",
		Keys: map[string]cluster.Identity{"admin": {Principal: "operator", SecretAccessKey: strings.Repeat("a", 32), Roles: []string{"admin"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, end := context.WithTimeout(context.Background(), 5*time.Second)
		defer end()
		_ = service.Close(stop)
	})
	files := func() *clusterfs.Server { return service }
	status := a.Status()
	generation := metaServiceGeneration{authority: a, expected: status, servingDrain: a.ServingDrain}
	if err := generation.Gate(ctx); err != nil {
		t.Fatalf("generation before drain: %v", err)
	}

	drain, err := beginMetaServingDrain(ctx, a, files)
	if err != nil {
		t.Fatal(err)
	}
	if drain.NodeID != status.NodeID || drain.Incarnation != status.Incarnation ||
		drain.Term != status.Term || drain.Activation != status.Activation || len(drain.Evidence) == 0 {
		t.Fatalf("drain identity/evidence=%+v status=%+v", drain, status)
	}
	var proof clusterfs.QuiesceProof
	if err := json.Unmarshal(drain.Evidence, &proof); err != nil {
		t.Fatal(err)
	}
	if proof.Version != clusterfs.QuiesceProofVersion || proof.NodeID != "meta" ||
		proof.ClusterID != status.ClusterID || len(proof.Namespaces) == 0 || proof.Namespaces[0].MutationOps != 0 {
		t.Fatalf("durable quiesce proof=%+v", proof)
	}

	// The same generation admission used by direct publication,
	// create-with-lease and placement commits must fail closed with a definite
	// EBUSY after the drain is applied. A new Authority status snapshot does not
	// fabricate a fresh serving generation.
	err = generation.Gate(ctx)
	if !errors.Is(err, syscall.EBUSY) || !errors.Is(err, cm.ErrServingDrained) {
		t.Fatalf("post-drain gate error=%v", err)
	}
	if err := a.ViewBarrier(ctx, func(live cm.Status) error { return generation.check(live) }); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("linearized post-drain generation check=%v", err)
	}

	// A repeated begin returns the exact applied record and never creates a
	// second epoch; it must not silently report a fresh quiesce proof.
	retry, err := beginMetaServingDrain(ctx, a, files)
	if !errors.Is(err, cm.ErrServingDrained) || retry.ID != drain.ID || retry.Epoch != drain.Epoch {
		t.Fatalf("repeated begin drain=%+v err=%v", retry, err)
	}

	if err := a.EndServingDrain(ctx, drain.NodeID, drain.ID, drain.Epoch); err != nil {
		t.Fatal(err)
	}
	if err := generation.Gate(ctx); err != nil {
		t.Fatalf("generation after exact End: %v", err)
	}
}
