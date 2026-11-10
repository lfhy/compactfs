package auth

import (
	"errors"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// addAuthReplicaIdentities generates the explicit paired identities used by paired fixtures.
func addAuthReplicaIdentities(auth *cluster.Config, primaryURL, standbyURL string) (map[string]authHAConfig, error) {
	if auth == nil || auth.Role != "auth" {
		return nil, errors.New("Auth role config required")
	}
	a, err := conf.NormalizeBaseURL(primaryURL, false)
	if err != nil {
		return nil, err
	}
	b, err := conf.NormalizeBaseURL(standbyURL, false)
	if err != nil {
		return nil, err
	}
	incarnation, err := cluster.NewSecret()
	if err != nil {
		return nil, err
	}
	if auth.Identities == nil {
		auth.Identities = make(map[string]cluster.Identity)
	}
	configs := make(map[string]authHAConfig, 2)
	for _, id := range []string{"auth-a", "auth-b"} {
		ak, err := cluster.NewSecret()
		if err != nil {
			return nil, err
		}
		sk, err := cluster.NewSecret()
		if err != nil {
			return nil, err
		}
		auth.Identities[ak] = cluster.Identity{Principal: id, SecretAccessKey: sk, Roles: []string{"meta"}}
		cfg := authHAConfig{Version: 1, ClusterID: auth.ClusterID, ReplicaID: id, Epoch: 1, Incarnation: incarnation, AccessKeyID: ak, SecretAccessKey: sk}
		if id == "auth-a" {
			cfg.Role = cm.Leader
			cfg.PeerReplicaID = "auth-b"
			cfg.PeerServer = b
		} else {
			cfg.Role = cm.Follower
			cfg.PeerReplicaID = "auth-a"
			cfg.PeerServer = a
		}
		configs[id+"-ha.json"] = cfg
	}
	return configs, nil
}
