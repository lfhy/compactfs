package auth

import (
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthAuthorityConfigExplicitlyUsesPairedV1(t *testing.T) {
	cfg := authAuthorityConfig(authHAConfig{
		ClusterID: "cluster", ReplicaID: "auth-a", PeerReplicaID: "auth-b",
		Incarnation: "generation", Epoch: 7, Role: cm.Leader,
	}, "/state/auth.db", &authHAOptions{})
	if cfg.Engine != cm.EnginePairedAuthority || cfg.EngineVersion != cm.EngineVersionV1 || cfg.Weighted {
		t.Fatalf("engine=%q version=%d weighted=%t", cfg.Engine, cfg.EngineVersion, cfg.Weighted)
	}
}
