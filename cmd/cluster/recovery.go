package clusterruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"

	lfhflag "github.com/lfhy/flag"
)

// RecoveryMaterials describes an offline replacement group without owning native databases.
type RecoveryMaterials struct {
	ConfigPath, OutDir, Members, Journal string
}

// Build validates and atomically publishes a new group and its one-time voting images.
// Every original voter must already be stopped or isolated.
func (c *RecoveryMaterials) Build(alias, selfEndpoint string, out io.Writer) error {
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.ConfigPath))
	if err != nil {
		return err
	}
	if cfg.Consensus == nil {
		return errors.New("raft-init需要包含原共识组的完整服务身份配置")
	}
	if cfg.Consensus.Engine == "hashicorp-raft" {
		return errors.New("raft-init暂不转换HashiCorp Raft；请使用离线 migration executor，不能回退生成 weighted 材料")
	}
	journal := ""
	if c.Journal != "" {
		// Freeze one offline image for every member. Copying independently from
		// a mutable pathname could otherwise provision different commit prefixes.
		frozen, err := os.CreateTemp("", ".compactfs-raft-source-*")
		if err != nil {
			return err
		}
		journal = frozen.Name()
		defer os.Remove(journal)
		source, err := os.Open(conf.ExpandUser(c.Journal))
		if err != nil {
			_ = frozen.Close()
			return err
		}
		n, copyErr := io.Copy(frozen, io.LimitReader(source, cm.MaxSnapshotBytes+1))
		err = errors.Join(copyErr, source.Close(), frozen.Sync(), frozen.Close())
		if err != nil {
			return err
		}
		if n < 1 || n > cm.MaxSnapshotBytes {
			return errors.New("authority journal is empty or exceeds1GiB")
		}
		image, err := os.Open(journal)
		if err != nil {
			return err
		}
		status, inspectErr := cm.InspectRecord(image)
		err = errors.Join(inspectErr, image.Close())
		if err != nil {
			return err
		}
		if status.ClusterID != cfg.ClusterID || status.Epoch != cfg.AuthEpoch || status.Incarnation != cfg.Incarnation || status.Pending || status.Last != status.Committed || status.Applied != status.Committed {
			return errors.New("stable authority journal must match the input cluster and signing generation")
		}
	}
	members := append([]cluster.ConsensusMember(nil), cfg.Consensus.Members...)
	if c.Members != "" {
		members, err = ParseRaftMembers(c.Members)
		if err != nil {
			return err
		}
	}
	if len(members) == 0 {
		if selfEndpoint == "" {
			selfEndpoint = cfg.MetaServer
		}
		members = []cluster.ConsensusMember{{ID: cfg.ReplicaID, Endpoint: selfEndpoint, Weight: 1, Priority: 100}}
	}
	groupID, err := cluster.NewSecret()
	if err != nil {
		return err
	}
	generation := cfg.Consensus.Generation
	if generation == 0 {
		generation = 1
	}
	if generation == ^uint64(0) {
		return errors.New("consensus generation exhausted")
	}
	generation++
	configs := make(map[string]cluster.Config, len(members)+1)
	for i, member := range members {
		if member.ID == "auth" || member.ID == "meta" || filepath.Base(member.ID) != member.ID || member.ID == "." || member.ID == ".." {
			return errors.New("physical Raft member ID conflicts with an output filename")
		}
		var ak, secret string
		for key, id := range cfg.Identities {
			if id.Principal == member.ID && IdentityHasRole(id, "meta") {
				if ak != "" {
					return fmt.Errorf("member %s has more than one physical service AK", member.ID)
				}
				ak, secret = key, id.SecretAccessKey
			}
		}
		if ak == "" {
			return fmt.Errorf("member %s lacks an existing physical service AK/SK", member.ID)
		}
		next := cfg
		next.ReplicaID, next.ReplicaAccessKeyID, next.ReplicaSecretAccessKey = member.ID, ak, secret
		next.PeerReplicaID, next.PeerServer, next.AuthorityRole = "", "", ""
		next.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: groupID, Generation: generation, Members: append([]cluster.ConsensusMember(nil), members...), BootstrapFile: member.ID + ".raft-bootstrap.db"}
		configs[member.ID+".json"] = next
		if i == 0 {
			configs[alias+".json"] = next
		}
	}
	files := map[string][]byte{}
	if journal == "" {
		files, err = BootstrapImages(configs)
		if err != nil {
			return err
		}
	}
	for name, identity := range configs {
		body, err := MarshalConfig(identity)
		if err != nil {
			return err
		}
		files[name] = body
	}
	destination, err := filepath.Abs(conf.ExpandUser(c.OutDir))
	if err != nil {
		return err
	}
	if _, err = os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return fmt.Errorf("refuse existing Raft material directory: %w", err)
	}
	parent := filepath.Dir(destination)
	if err = utils.MkdirAll(parent, 0700); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(parent, ".compactfs-raft-recovery-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if err = conf.WriteNew(filepath.Join(stage, name), files[name]); err != nil {
			return err
		}
	}
	if journal != "" {
		// A retained journal can be large. Materialize one member's WAL at a
		// time directly in the unpublished directory, rather than retaining
		// every member image in memory at once.
		for name, identity := range configs {
			if name != identity.ReplicaID+".json" {
				continue
			}
			if err = identity.Validate(); err != nil {
				return err
			}
			nodeDir, err := os.MkdirTemp(stage, ".member-genesis-")
			if err != nil {
				return err
			}
			if err = initializeRaftImage(identity, nodeDir, journal); err != nil {
				return err
			}
			if err = os.Rename(filepath.Join(nodeDir, "weighted-raft.db"), filepath.Join(stage, identity.Consensus.BootstrapFile)); err != nil {
				return err
			}
			if err = os.Remove(nodeDir); err != nil {
				return err
			}
		}
	}
	if err = utils.SyncDir(stage); err != nil {
		return err
	}
	if err = PublishDirectory(stage, destination); err != nil {
		return err
	}
	if err = utils.SyncDir(parent); err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(map[string]any{"directory": destination, "group_id": groupID, "generation": generation, "members": members, "signing_epoch": cfg.AuthEpoch, "incarnation": cfg.Incarnation, "native_state_unchanged": true, "journal_replayed": journal != "", "old_voters_must_be_stopped_and_isolated": true})
}

// BindRecoveryFlags binds the common material inputs to the owning command schema.
func BindRecoveryFlags(f *lfhflag.FlagSet) *RecoveryMaterials {
	c := &RecoveryMaterials{}
	f.StringVar(&c.ConfigPath, "cluster-config", "", "停止的原成员身份配置；保留账号、节点密钥和STS代数")
	f.StringVar(&c.OutDir, "out-dir", "", "全新私有目录，原子发布新共识组身份和一次性投票材料")
	f.StringVar(&c.Members, "members", "", "可选ID@baseURL@weight@priority的CSV；成员必须已有独立服务AK/SK")
	return c
}
