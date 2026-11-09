package cmd

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
)

func (c *serverCommand) initialize() error {
	if c.namespaceKeys < 1 || c.namespaceKeys > 16 {
		return errors.New("namespace-keys 范围为 1..16")
	}
	namespaces := map[string]string{"": ""}
	if c.initNamespaces != "" {
		for _, value := range strings.Split(c.initNamespaces, ",") {
			if strings.TrimSpace(value) == "" {
				return errors.New("namespaces 不能包含空名称")
			}
			name, err := cluster.CanonicalNamespace(value)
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
	directory, err := filepath.Abs(expandUser(c.directory))
	if err != nil {
		return err
	}
	metaServer, err := clusterBaseURL(c.metaServer, false)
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
	if err := addMetadataReplicaIdentities(&meta, configs, c.standbyServer); err != nil {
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
	extraConfigs := map[string][]byte{}
	if c.initAuthStandby != "" {
		replicas, e := addAuthReplicaIdentities(&authConfig, c.initAuthServer, c.initAuthStandby)
		if e != nil {
			return e
		}
		for name, replica := range replicas {
			body, e := json.MarshalIndent(replica, "", "  ")
			if e != nil {
				return e
			}
			extraConfigs[name] = append(body, '\n')
		}
	}
	configs["auth.json"] = authConfig
	configs["meta.json"] = meta
	for name := range configs {
		if _, err := os.Lstat(filepath.Join(directory, name)); err == nil {
			return fmt.Errorf("拒绝覆盖已有角色配置 %s", name)
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	for name := range extraConfigs {
		if _, err := os.Lstat(filepath.Join(directory, name)); !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("refuse existing Auth HA config %s", name)
		}
	}
	created := []string{}
	for name, cfg := range configs {
		data, err := jsonMarshalClusterConfig(cfg)
		if err != nil {
			return err
		}
		path := filepath.Join(directory, name)
		if err := writeNewConfig(path, data); err != nil {
			for _, owned := range created {
				_ = os.Remove(owned)
			}
			return err
		}
		created = append(created, path)
	}
	for name, body := range extraConfigs {
		path := filepath.Join(directory, name)
		if err := writeNewConfig(path, body); err != nil {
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
