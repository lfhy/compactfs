package clustercli

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/utils/raft"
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

func parseRaftInitMembers(value string) ([]cluster.ConsensusMember, error) {
	if value == "" {
		return nil, nil
	}
	var members []cluster.ConsensusMember
	seenIDs, seenEndpoints := map[string]bool{}, map[string]bool{}
	var total uint64
	eligible := false
	for _, item := range strings.Split(value, ",") {
		parts := strings.Split(strings.TrimSpace(item), "@")
		if len(parts) != 4 {
			return nil, errors.New("Raft member requires ID@HTTP(S)-base-URL@weight@priority")
		}
		id := parts[0]
		if id == "" || len(id) > 128 || strings.TrimSpace(id) != id || id == "." || id == ".." || strings.ContainsAny(id, "/\\\x00\r\n\t ") {
			return nil, errors.New("invalid Raft physical member ID")
		}
		endpoint, err := cmdconfig.NormalizeBaseURL(parts[1], false)
		if err != nil {
			return nil, fmt.Errorf("Raft member %s endpoint: %w", id, err)
		}
		weight, err := strconv.ParseUint(parts[2], 10, 64)
		if err != nil || weight > 1_000_000 {
			return nil, fmt.Errorf("Raft member %s requires an unsigned integer weight", id)
		}
		priority, err := strconv.ParseUint(parts[3], 10, 32)
		if err != nil || priority > 10_000 || weight == 0 && priority != 0 {
			return nil, fmt.Errorf("Raft member %s requires an unsigned 32-bit priority", id)
		}
		if seenIDs[id] || seenEndpoints[endpoint] {
			return nil, errors.New("Raft member IDs and endpoints must be unique")
		}
		if ^uint64(0)-total < weight {
			return nil, errors.New("Raft total voting weight overflows uint64")
		}
		total += weight
		eligible = eligible || weight > 0 && priority > 0
		seenIDs[id], seenEndpoints[endpoint] = true, true
		members = append(members, cluster.ConsensusMember{ID: id, Endpoint: endpoint, Weight: weight, Priority: uint32(priority)})
	}
	if len(members) < 1 || len(members) > 31 || !eligible || total == 0 {
		return nil, errors.New("Raft initialization requires 1..31 members and a positive-weight, positive-priority candidate")
	}
	return members, nil
}

func addRaftReplicaConfigs(meta, auth *cluster.Config, configs map[string]cluster.Config, options *clusterRaftInitOptions) error {
	if options == nil {
		return nil
	}
	metaMembers, err := parseRaftInitMembers(options.metaMembers)
	if err != nil {
		return err
	}
	authMembers, err := parseRaftInitMembers(options.authMembers)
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

func raftBootstrapImages(configs map[string]cluster.Config) (map[string][]byte, error) {
	files := make(map[string][]byte)
	for name, cfg := range configs {
		if cfg.Consensus == nil || name != cfg.ReplicaID+".json" {
			continue
		}
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
		directory, err := os.MkdirTemp("", ".compactfs-raft-bootstrap-")
		if err != nil {
			return nil, err
		}
		err = initializeRaftImage(cfg, directory, "")
		var body []byte
		if err == nil {
			body, err = os.ReadFile(filepath.Join(directory, "weighted-raft.db"))
		}
		err = errors.Join(err, os.RemoveAll(directory))
		if err != nil {
			return nil, err
		}
		files[cfg.Consensus.BootstrapFile] = body
	}
	return files, nil
}

func initializeRaftImage(cfg cluster.Config, directory, journal string) error {
	members := make([]raft.Member, len(cfg.Consensus.Members))
	for i, member := range cfg.Consensus.Members {
		members[i] = raft.Member{ID: member.ID, Weight: member.Weight, Priority: member.Priority}
	}
	initial := raft.Config{Directory: directory, ClusterID: cfg.Consensus.GroupID, NodeID: cfg.ReplicaID, Members: members, MaxEntryBytes: 44 << 20, MaxBatchEntries: 32}
	if journal == "" {
		return raft.Initialize(initial)
	}
	source, err := os.Open(journal)
	if err != nil {
		return err
	}
	return errors.Join(cm.InitializeWeightedRaftFromAuthority(initial, source), source.Close())
}
