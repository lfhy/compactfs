package server

import (
	"fmt"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"

	lfhflag "github.com/lfhy/flag"
)

type clusterRaftInitOptions struct {
	metaMembers string
	authMembers string
}

func bindClusterRaftInitFlags(flags *lfhflag.FlagSet) *clusterRaftInitOptions {
	o := &clusterRaftInitOptions{}
	flags.StringVar(&o.metaMembers, "meta-raft-members", "", "Meta固定成员ID@HTTP地址@投票权重@选主优先级，逗号分隔；权重0仅学习，优先级0不参选")
	flags.StringVar(&o.authMembers, "auth-raft-members", "", "Auth固定成员ID@HTTP地址@投票权重@选主优先级，逗号分隔；省略创建本机单成员")
	return o
}

func addRaftReplicaConfigs(meta, auth *cluster.Config, configs map[string]cluster.Config, options *clusterRaftInitOptions) error {
	if options == nil {
		return nil
	}
	metaMembers, err := clusterruntime.ParseRaftMembers(options.metaMembers)
	if err != nil {
		return err
	}
	authMembers, err := clusterruntime.ParseRaftMembers(options.authMembers)
	if err != nil {
		return err
	}
	// Every physical member has a distinct long-term service credential. All
	// Auth replicas receive the same complete seed, including Meta identities.
	for _, group := range []struct {
		role    string
		members []cluster.ConsensusMember
	}{{"meta", metaMembers}, {"auth", authMembers}} {
		if len(group.members) == 0 {
			continue
		}
		groupID, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		for i, member := range group.members {
			name := member.ID + ".json"
			_, exists := configs[name]
			if exists || member.ID == "meta" || member.ID == "auth" {
				return fmt.Errorf("Raft member ID conflicts with generated role file %s", name)
			}
			ak, err := cluster.NewSecret()
			if err != nil {
				return err
			}
			sk, err := cluster.NewSecret()
			if err != nil {
				return err
			}
			meta.Identities[ak] = cluster.Identity{Principal: member.ID, SecretAccessKey: sk, Roles: []string{"meta"}}
			// The Auth config borrows the same seed maps from Meta during init.
			auth.Identities[ak] = meta.Identities[ak]
			cfg := *meta
			if group.role == "auth" {
				cfg = *auth
			}
			cfg.ReplicaID, cfg.ReplicaAccessKeyID, cfg.ReplicaSecretAccessKey = member.ID, ak, sk
			cfg.PeerReplicaID, cfg.PeerServer, cfg.AuthorityRole = "", "", ""
			cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: groupID, Generation: 1, Members: append([]cluster.ConsensusMember(nil), group.members...), BootstrapFile: member.ID + ".raft-bootstrap.db"}
			configs[name] = cfg
			if i == 0 {
				if group.role == "meta" {
					*meta = cfg
				} else {
					*auth = cfg
				}
			}
		}
		if group.role == "meta" {
			servers := make([]string, len(group.members))
			for i, member := range group.members {
				servers[i] = member.Endpoint
			}
			meta.MetaServers, auth.MetaServers = servers, servers
			for name, cfg := range configs {
				cfg.MetaServers = append([]string(nil), servers...)
				configs[name] = cfg
			}
		}
	}
	return nil
}
