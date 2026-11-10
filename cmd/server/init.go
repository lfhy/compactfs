package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/namespace"
)

func (c *Command) initialize() error {
	if c.namespaceKeys < 1 || c.namespaceKeys > 16 {
		return errors.New("namespace-keys 范围为 1..16")
	}
	if c.raftInit == nil {
		c.raftInit = &clusterRaftInitOptions{}
	}
	if c.raftInit.metaMembers == "" {
		c.raftInit.metaMembers = "meta-a@" + c.metaServer + "@1@100"
	}
	if c.raftInit.authMembers == "" {
		endpoint := c.initAuthServer
		if endpoint == "" {
			endpoint = "http://127.0.0.1:7430"
		}
		c.raftInit.authMembers = "auth-a@" + endpoint + "@1@100"
	}
	if c.initAuthStandby != "" {
		return errors.New("auth-raft-members 与 auth-standby-server 不能同时使用")
	}
	namespaces := map[string]string{"": ""}
	if c.initNamespaces != "" {
		for _, value := range strings.Split(c.initNamespaces, ",") {
			if strings.TrimSpace(value) == "" {
				return errors.New("namespaces 不能包含空名称")
			}
			name, err := namespace.CanonicalName(value)
			if err != nil {
				return err
			}
			if name == "" {
				continue
			}
			if _, exists := namespaces[name]; exists {
				return fmt.Errorf("重复命名空间 %s", name)
			}
			if len(namespaces) >= 64 {
				return errors.New("命名空间总数不能超过64（含默认空间）")
			}
			id, err := cluster.NewSecret()
			if err != nil {
				return err
			}
			namespaces[name] = id
		}
	}
	directory, err := filepath.Abs(conf.ExpandUser(c.directory))
	if err != nil {
		return err
	}
	metaServer, err := conf.NormalizeBaseURL(c.metaServer, false)
	if err != nil {
		return err
	}
	clusterID, err := cluster.NewSecret()
	if err != nil {
		return err
	}
	incarnation, err := cluster.NewSecret()
	if err != nil {
		return err
	}
	base := cluster.Config{Version: cluster.ProtocolVersion, ClusterID: clusterID, Incarnation: incarnation, MetaNodeID: "meta", MetaServer: metaServer, AuthEpoch: 1}
	base.MultiUser = c.multiUser || c.initNamespaces != ""
	if base.MultiUser {
		base.Namespaces = namespaces
	}
	meta := base
	meta.Role = "meta"
	meta.NodeID = "meta"
	meta.Identities = map[string]cluster.Identity{}
	meta.NodeKeys = map[string]cluster.NodeKeys{}
	newNodeKeys := func() (cluster.NodeKeys, error) {
		t, err := cluster.NewSecret()
		if err != nil {
			return cluster.NodeKeys{}, err
		}
		s, err := cluster.NewSecret()
		if err != nil {
			return cluster.NodeKeys{}, err
		}
		r, err := cluster.NewSecret()
		return cluster.NodeKeys{TokenKey: t, SecretKey: s, ReceiptKey: r}, err
	}
	metaKeys, err := newNodeKeys()
	if err != nil {
		return err
	}
	meta.NodeKeys["meta"] = metaKeys
	configs := map[string]cluster.Config{}
	for _, role := range []string{"client", "reader", "admin"} {
		id, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		secret, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		cfg := base
		cfg.Role = role
		cfg.AccessKeyID = id
		cfg.SecretAccessKey = secret
		configs[role+".json"] = cfg
		meta.Identities[id] = cluster.Identity{Principal: role, SecretAccessKey: secret, Roles: []string{role}}
	}
	for name, namespaceID := range namespaces {
		for _, role := range []string{"client", "reader"} {
			for index := 1; index <= c.namespaceKeys; index++ {
				if name == "" && index == 1 {
					continue // Keep the established client.json / reader.json.
				}
				ak, err := cluster.NewSecret()
				if err != nil {
					return err
				}
				sk, err := cluster.NewSecret()
				if err != nil {
					return err
				}
				cfg := base
				cfg.Role, cfg.NamespaceID = role, namespaceID
				cfg.AccessKeyID, cfg.SecretAccessKey = ak, sk
				principal := role
				filename := fmt.Sprintf("%s-%d.json", role, index)
				if name != "" {
					principal += ":" + namespaceID
					filename = fmt.Sprintf("%s-%s-%d.json", role, name, index)
				}
				configs[filename] = cfg
				meta.Identities[ak] = cluster.Identity{Principal: principal, NamespaceID: namespaceID, SecretAccessKey: sk, Roles: []string{role}}
			}
		}
	}
	for i := 1; i <= c.dataNodes; i++ {
		nodeID := fmt.Sprintf("data-%d", i)
		keys, err := newNodeKeys()
		if err != nil {
			return err
		}
		id, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		secret, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		cfg := base
		cfg.Role = "data"
		cfg.NodeID = nodeID
		cfg.AccessKeyID = id
		cfg.SecretAccessKey = secret
		cfg.OwnKeys = &keys
		configs[nodeID+".json"] = cfg
		meta.NodeKeys[nodeID] = keys
		meta.Identities[id] = cluster.Identity{Principal: nodeID, SecretAccessKey: secret, Roles: []string{"node"}}
		meta.DataNodeIDs = append(meta.DataNodeIDs, nodeID)
	}
	if err := addComputeIdentities(base, &meta, configs, c.computeNodes); err != nil {
		return err
	}
	meta.ReplicaAccessKeyID, err = cluster.NewSecret()
	if err != nil {
		return err
	}
	meta.ReplicaSecretAccessKey, err = cluster.NewSecret()
	if err != nil {
		return err
	}
	meta.Identities[meta.ReplicaAccessKeyID] = cluster.Identity{Principal: "meta", SecretAccessKey: meta.ReplicaSecretAccessKey, Roles: []string{"meta"}}
	authConfig := meta
	authConfig.Role = "auth"
	authConfig.NodeID = "auth"
	authConfig.ReplicaAccessKeyID = ""
	authConfig.ReplicaSecretAccessKey = ""
	if err := addRaftReplicaConfigs(&meta, &authConfig, configs, c.raftInit); err != nil {
		return err
	}
	configs["auth.json"] = authConfig
	configs["meta.json"] = meta
	files, err := clusterruntime.BootstrapImages(configs)
	if err != nil {
		return err
	}
	for name, cfg := range configs {
		data, err := clusterruntime.MarshalConfig(cfg)
		if err != nil {
			return err
		}
		files[name] = data
	}
	for name := range files {
		if _, err := os.Lstat(filepath.Join(directory, name)); err == nil {
			return fmt.Errorf("拒绝覆盖已有角色配置 %s", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	created := []string{}
	for name, data := range files {
		path := filepath.Join(directory, name)
		if err := conf.WriteNew(path, data); err != nil {
			for _, owned := range created {
				_ = os.Remove(owned)
			}
			return err
		}
		created = append(created, path)
	}
	fmt.Fprintf(os.Stdout, "cluster=%s roles=%s\n", clusterID, directory)
	return nil
}
