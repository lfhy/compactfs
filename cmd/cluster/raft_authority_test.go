package clusterruntime

import (
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthorityConfigExplicitlyKeepsWeightedV1Default(t *testing.T) {
	cfg := AuthorityConfig(cluster.Config{
		ClusterID: "cluster", ReplicaID: "meta-a", Incarnation: "generation", AuthEpoch: 7,
		Consensus: &cluster.ConsensusConfig{GroupID: "meta-group"},
	}, "/tmp/authority")
	if cfg.Engine != cm.EngineWeightedRaft || cfg.EngineVersion != cm.EngineVersionV1 || !cfg.Weighted {
		t.Fatalf("engine=%q version=%d weighted=%t", cfg.Engine, cfg.EngineVersion, cfg.Weighted)
	}
}
