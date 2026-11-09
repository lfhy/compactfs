package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
)

// Config is an offline role-scoped identity file. Client files contain only one
// client identity; data files contain only their own identity and node keys.
// Only the metadata authority owns all issued identities and node keys.
type Config struct {
	Version                int                 `json:"version"`
	Role                   string              `json:"role"`
	ClusterID              string              `json:"cluster_id"`
	Incarnation            string              `json:"incarnation"`
	MetaNodeID             string              `json:"meta_node_id"`
	MetaServer             string              `json:"meta_server"`
	NodeID                 string              `json:"node_id,omitempty"`
	AccessKeyID            string              `json:"access_key_id,omitempty"`
	SecretAccessKey        string              `json:"secret_access_key,omitempty"`
	AuthEpoch              uint64              `json:"auth_epoch,omitempty"`
	Identities             map[string]Identity `json:"identities,omitempty"`
	NodeKeys               map[string]NodeKeys `json:"node_keys,omitempty"`
	OwnKeys                *NodeKeys           `json:"own_keys,omitempty"`
	ReplicaID              string              `json:"replica_id,omitempty"`
	PeerReplicaID          string              `json:"peer_replica_id,omitempty"`
	PeerServer             string              `json:"peer_server,omitempty"`
	AuthorityRole          string              `json:"authority_role,omitempty"`
	ReplicaAccessKeyID     string              `json:"replica_access_key_id,omitempty"`
	ReplicaSecretAccessKey string              `json:"replica_secret_access_key,omitempty"`
	DataNodeIDs            []string            `json:"data_node_ids,omitempty"`
}

func LoadConfig(path string) (Config, error) {
	var cfg Config
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	decoder := json.NewDecoder(io.LimitReader(f, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("read cluster config: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return Config{}, errors.New("cluster config must contain exactly one JSON value")
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	if c.Version != ProtocolVersion || c.ClusterID == "" || c.Incarnation == "" || c.MetaNodeID == "" || c.MetaServer == "" {
		return errors.New("invalid cluster config identity or version")
	}
	switch c.Role {
	case "auth":
		if c.NodeID != "auth" || len(c.Identities) == 0 || len(c.NodeKeys) == 0 || c.OwnKeys != nil || c.AccessKeyID != "" || c.SecretAccessKey != "" || c.AuthorityRole != "" {
			return errors.New("invalid standalone auth config")
		}
	case "meta":
		if c.NodeID != c.MetaNodeID || len(c.Identities) == 0 || len(c.NodeKeys) == 0 || c.OwnKeys != nil || c.AccessKeyID != "" || c.SecretAccessKey != "" {
			return errors.New("invalid metadata authority config")
		}
		if c.AuthorityRole != "" && ((c.AuthorityRole != "leader" && c.AuthorityRole != "follower") || c.ReplicaID == "" || c.PeerReplicaID == "" || c.ReplicaID == c.PeerReplicaID || c.PeerServer == "" || c.ReplicaAccessKeyID == "" || len(c.ReplicaSecretAccessKey) < 32) {
			return errors.New("invalid paired metadata replica config")
		}
	case "data", "compress":
		if c.NodeID == "" || c.AccessKeyID == "" || len(c.SecretAccessKey) < 32 || c.OwnKeys == nil || len(c.NodeKeys) != 0 || len(c.Identities) != 0 {
			return errors.New("invalid data role config")
		}
	case "client", "reader", "admin":
		if c.AccessKeyID == "" || len(c.SecretAccessKey) < 32 || c.NodeID != "" || c.OwnKeys != nil || len(c.NodeKeys) != 0 || len(c.Identities) != 0 {
			return errors.New("invalid client role config")
		}
	default:
		return errors.New("unsupported cluster config role")
	}
	return nil
}

func (c Config) RPCConfig() RPCClientConfig {
	return RPCClientConfig{ClusterID: c.ClusterID, NodeID: c.MetaNodeID, AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey}
}

func (c Config) Authority() (*Authority, error) {
	nodes := c.NodeKeys
	if (c.Role == "data" || c.Role == "compress") && c.OwnKeys != nil {
		nodes = map[string]NodeKeys{c.NodeID: *c.OwnKeys}
	}
	return NewAuthority(AuthorityConfig{ClusterID: c.ClusterID, Incarnation: c.Incarnation, AuthEpoch: c.AuthEpoch, Nodes: nodes})
}
