package clusterauth

import (
	"context"
	"github.com/lfhy/compactfs/fs/cluster"
	"path/filepath"
	"strings"
	"testing"
)

func TestReplicationDigestCanonicalStateAndBootstrapDivergence(t *testing.T) {
	ctx := context.Background()
	cfg := adminConfig(t)
	a, _ := testServer(t, cfg)
	other := cfg
	other.StatePath = filepath.Join(t.TempDir(), "replica.db")
	b, _ := testServer(t, other)
	first, err := a.ReplicationDigest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	equal, err := b.ReplicationDigest(ctx)
	if err != nil || first != equal {
		t.Fatalf("identical seeds have different logical digests %s %s %v", first, equal, err)
	}
	if err = b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	b, err = NewServer(other)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	reopened, err := b.ReplicationDigest(ctx)
	if err != nil || reopened != first {
		t.Fatalf("Gob map rewrite changed digest: %s %s %v", first, reopened, err)
	}
	if err = a.DisableKey(ctx, "client-ak"); err != nil {
		t.Fatal(err)
	}
	changed, _ := a.ReplicationDigest(ctx)
	if changed == first {
		t.Fatal("revocation did not change digest")
	}
	fork := cfg
	fork.StatePath = filepath.Join(t.TempDir(), "different-seed.db")
	fork.Identity.Identities = make(map[string]cluster.Identity, len(cfg.Identity.Identities))
	for ak, id := range cfg.Identity.Identities {
		fork.Identity.Identities[ak] = id
	}
	identity := fork.Identity.Identities["client-ak"]
	identity.SecretAccessKey = strings.Repeat("z", 32)
	fork.Identity.Identities["client-ak"] = identity
	c, _ := testServer(t, fork)
	different, _ := c.ReplicationDigest(ctx)
	if different == first {
		t.Fatal("different bootstrap secret hidden by empty equal WAL")
	}
}
