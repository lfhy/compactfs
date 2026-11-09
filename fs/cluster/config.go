package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"time"
)

// Config is an offline role-scoped identity file. Client files contain only one
// client identity; data files contain only their own identity and node keys.
// Meta and standalone Auth role files own identity and node-key catalogs.
type Config struct {
	Version                int                 `json:"version"`
	Role                   string              `json:"role"`
	Region                 string              `json:"region,omitempty"`
	ClusterID              string              `json:"cluster_id"`
	Incarnation            string              `json:"incarnation"`
	MetaNodeID             string              `json:"meta_node_id"`
	MetaServer             string              `json:"meta_server"`
	MetaServers            []string            `json:"meta_servers,omitempty"`
	Consensus              *ConsensusConfig    `json:"consensus,omitempty"`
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
	MultiUser              bool                `json:"multi_user,omitempty"`
	Namespaces             map[string]string   `json:"namespaces,omitempty"`
	NamespaceID            string              `json:"namespace_id,omitempty"`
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
	if err := c.validateNamespaces(); err != nil {
		return err
	}
	if err := c.validateConsensus(); err != nil {
		return err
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

// CanonicalNamespace maps the optional root alias to the default namespace.
// Display names are separate from immutable opaque IDs and never become paths.
func CanonicalNamespace(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || name == "root" {
		return "", nil
	}
	if len(name) > 64 || name[0] == '.' || name[0] == '-' || name[0] == '_' {
		return "", errors.New("invalid namespace name")
	}
	for _, ch := range name {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_' || ch == '.') {
			return "", errors.New("invalid namespace name")
		}
	}
	return name, nil
}

// ValidNamespaceID accepts a bounded opaque identifier, or the legacy default.
func ValidNamespaceID(id string) bool {
	if len(id) > 128 {
		return false
	}
	for _, ch := range id {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_') {
			return false
		}
	}
	return true
}

func (c Config) validateNamespaces() error {
	if !c.MultiUser {
		if c.NamespaceID != "" {
			return errors.New("namespace requires multi_user")
		}
		for name, id := range c.Namespaces {
			if name != "" && name != "root" || id != "" {
				return errors.New("named namespaces require multi_user")
			}
		}
	} else if id, ok := c.Namespaces[""]; !ok || id != "" {
		return errors.New("namespace catalog must contain the default empty ID")
	}
	seen := map[string]bool{}
	for name, id := range c.Namespaces {
		canonical, err := CanonicalNamespace(name)
		if err != nil || canonical != name && name != "root" || !ValidNamespaceID(id) || canonical == "" && id != "" || canonical != "" && id == "" {
			return errors.New("invalid namespace catalog")
		}
		if canonical != "" && seen[id] {
			return errors.New("namespace IDs must be unique")
		}
		seen[id] = true
	}
	if len(seen) > 64 {
		return errors.New("namespace catalog exceeds 64 namespaces including default")
	}
	if c.NamespaceID != "" && (c.Role != "client" && c.Role != "reader" || !c.HasNamespaceID(c.NamespaceID)) {
		return errors.New("role namespace must be a known client namespace")
	}
	for _, identity := range c.Identities {
		user, service := false, false
		for _, role := range identity.Roles {
			if role == "client" || role == "reader" {
				user = true
			} else {
				service = true
			}
		}
		if user && service || !user && identity.NamespaceID != "" || user && !c.HasNamespaceID(identity.NamespaceID) {
			return errors.New("identity namespace or role scope is invalid")
		}
	}
	return nil
}

func (c Config) ResolveNamespace(name string) (string, error) {
	name, err := CanonicalNamespace(name)
	if err != nil {
		return "", err
	}
	if name == "" {
		return "", nil
	}
	if id, ok := c.Namespaces[name]; c.MultiUser && ok && id != "" {
		return id, nil
	}
	return "", Error(CodeNotFound, "unknown namespace")
}

// NamespaceIDs returns a stable catalog view, always including the default.
func (c Config) NamespaceIDs() []string {
	ids := map[string]bool{"": true}
	if c.MultiUser {
		for _, id := range c.Namespaces {
			ids[id] = true
		}
	}
	result := make([]string, 0, len(ids))
	for id := range ids {
		result = append(result, id)
	}
	sort.Strings(result)
	return result
}

func (c Config) HasNamespaceID(id string) bool {
	if id == "" {
		return true
	}
	if c.MultiUser {
		for _, known := range c.Namespaces {
			if id == known {
				return true
			}
		}
	}
	return false
}

// AuthorizeGrant resolves an originating offline AK and checks its namespace
// and role. Multi-user clients must use AKs; only unique Meta service IDs keep
// the internal compatibility spelling. Meta still owns object/volume checks.
func (c Config) AuthorizeGrant(origin string, grant Grant) (Identity, error) {
	identity, ok := c.Identities[origin]
	if !ok {
		matches := 0
		for _, candidate := range c.Identities {
			if candidate.Principal == origin {
				identity = candidate
				matches++
			}
		}
		if matches != 1 || c.MultiUser && !identityRole(identity, "meta") {
			return Identity{}, Error(CodePermissionDenied, "originating access key required")
		}
	}
	if identity.Principal == "" || !identity.Expires.IsZero() && !time.Now().Before(identity.Expires) || !c.HasNamespaceID(grant.NamespaceID) {
		return Identity{}, Error(CodePermissionDenied, "unknown, expired or unscoped origin")
	}
	if identityRole(identity, "meta") {
		if identity.NamespaceID != "" || identityRole(identity, "client") || identityRole(identity, "reader") {
			return Identity{}, Error(CodePermissionDenied, "invalid metadata service scope")
		}
		return identity, nil
	}
	if !identityRole(identity, "client") && !identityRole(identity, "reader") || identity.NamespaceID != grant.NamespaceID {
		return Identity{}, Error(CodePermissionDenied, "grant outside identity namespace")
	}
	if !identityRole(identity, "client") && grant.Operation != "read" && grant.Operation != "file.read" {
		return Identity{}, Error(CodePermissionDenied, "read-only identity")
	}
	return identity, nil
}

func identityRole(identity Identity, role string) bool {
	for _, candidate := range identity.Roles {
		if candidate == role {
			return true
		}
	}
	return false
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
