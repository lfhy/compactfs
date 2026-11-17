package server

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

const eventualMetaDefaultBacklogBytes uint64 = 256 << 20

type eventualMetaOptions struct {
	consistency     string
	replicaOnly     bool
	replicaID       string
	replicaPeers    string
	backlogBytes    uint64
	retry           time.Duration
	timeout         time.Duration
	snapshotTimeout time.Duration
	snapshotBytes   uint64
}

func bindEventualMetaFlags(flags *lfhflag.FlagSet) *eventualMetaOptions {
	o := &eventualMetaOptions{}
	const section = "meta.replication"
	flags.StringConfigVar(&o.consistency, "meta-consistency", section, "consistency", "strict", "元数据一致性：strict 或显式 eventual")
	flags.BoolConfigVar(&o.replicaOnly, "replica-only", section, "replica_only", false, "仅接收 eventual 元数据复制，不提供文件服务")
	flags.StringConfigVar(&o.replicaID, "replica-id", section, "replica_id", "", "replica-only 接收者的独立身份")
	flags.StringConfigVar(&o.replicaPeers, "replica-peers", section, "peers", "", "Home 的异步副本，逗号分隔 ID@http(s)/ws(s) base URL")
	flags.Uint64ConfigVar(&o.backlogBytes, "replica-backlog-bytes", section, "backlog_bytes", eventualMetaDefaultBacklogBytes, "Home 未确认复制日志的最大字节数")
	flags.DurationConfigVar(&o.retry, "replica-retry", section, "retry", time.Second, "异步副本交付重试间隔")
	flags.DurationConfigVar(&o.timeout, "replica-timeout", section, "timeout", 10*time.Second, "单次副本 RPC 的超时")
	flags.DurationConfigVar(&o.snapshotTimeout, "replica-snapshot-timeout", section, "snapshot_timeout", 10*time.Minute, "快照捕获、传输和安装的总超时")
	flags.Uint64ConfigVar(&o.snapshotBytes, "replica-snapshot-bytes", section, "snapshot_bytes", 1<<30, "单份快照的最大字节数，最大1TiB")
	return o
}

func (o *eventualMetaOptions) enabled() bool { return o != nil && o.consistency == "eventual" }

func (o *eventualMetaOptions) Validate() error {
	if o == nil {
		return nil
	}
	if o.consistency != "strict" && o.consistency != "eventual" {
		return errors.New("meta-consistency must be strict or eventual")
	}
	if !o.enabled() {
		if o.replicaOnly || o.replicaID != "" || o.replicaPeers != "" || o.backlogBytes != eventualMetaDefaultBacklogBytes || o.retry != time.Second || o.timeout != 10*time.Second || o.snapshotTimeout != 10*time.Minute || o.snapshotBytes != 1<<30 {
			return errors.New("replica options require --meta-consistency=eventual")
		}
		return nil
	}
	if o.backlogBytes == 0 || o.retry <= 0 || o.timeout <= 0 || o.snapshotTimeout <= 0 || o.snapshotBytes == 0 || o.snapshotBytes > 1<<40 {
		return errors.New("replica budgets and timeouts must be positive; snapshot bytes must not exceed 1 TiB")
	}
	if o.replicaOnly {
		if !validEventualMetaID(o.replicaID) {
			return errors.New("replica-only requires a valid --replica-id")
		}
		if o.replicaPeers != "" {
			return errors.New("replica-only cannot configure Home replica-peers")
		}
	} else if o.replicaID != "" {
		return errors.New("replica-id requires --replica-only")
	} else if o.replicaPeers == "" {
		return errors.New("eventual Home requires nonempty --replica-peers")
	}
	_, err := o.Peers("")
	return err
}

type eventualMetaPeer struct {
	ID  string
	URL string
}

// Peers returns canonical base URLs; EventualSender appends its control path.
// sourceID is the authenticated Home principal, never a configured display name.
func (o *eventualMetaOptions) Peers(sourceID string) ([]eventualMetaPeer, error) {
	if o == nil || o.replicaPeers == "" {
		return nil, nil
	}
	items := strings.Split(o.replicaPeers, ",")
	if len(items) > 31 {
		return nil, errors.New("replica-peers supports at most 31 replicas")
	}
	result := make([]eventualMetaPeer, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		id, endpoint, found := strings.Cut(strings.TrimSpace(item), "@")
		if !found || !validEventualMetaID(id) || id == sourceID || seen[id] {
			return nil, errors.New("replica peers require unique ID@URL entries distinct from the Home identity")
		}
		u, err := url.Parse(endpoint)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "ws" && u.Scheme != "wss") {
			return nil, fmt.Errorf("replica peer %q requires an http(s) or ws(s) base URL without credentials, query or fragment", id)
		}
		seen[id] = true
		result = append(result, eventualMetaPeer{ID: id, URL: strings.TrimRight(u.String(), "/")})
	}
	return result, nil
}

// HomeConfig binds the stream to the approved source identity and generation.
// Replica-only instances use the same source generation but a distinct target ID.
func (o *eventualMetaOptions) HomeConfig(cfg cluster.Config) (meta.HomeConfig, error) {
	if err := o.Validate(); err != nil {
		return meta.HomeConfig{}, err
	}
	if !o.enabled() {
		return meta.HomeConfig{}, errors.New("eventual Home requires --meta-consistency=eventual")
	}
	source, err := o.SourcePrincipal(cfg)
	if err != nil {
		return meta.HomeConfig{}, err
	}
	if o.replicaOnly && o.replicaID == source {
		return meta.HomeConfig{}, errors.New("replica-id must differ from the Home source principal")
	}
	if _, err := o.Peers(source); err != nil {
		return meta.HomeConfig{}, err
	}
	if !validEventualMetaToken(cfg.Incarnation, 256) {
		return meta.HomeConfig{}, errors.New("eventual Home requires a valid cluster incarnation")
	}
	epoch := "eventual/" + cfg.Incarnation + "/" + source + "/" + strconv.FormatUint(cfg.AuthEpoch, 10)
	if !validEventualMetaToken(epoch, 256) {
		return meta.HomeConfig{}, errors.New("eventual Home epoch must be valid UTF-8 without control characters and at most 256 bytes")
	}
	return meta.HomeConfig{Domain: "namespace", HomeIncarnation: cfg.Incarnation, HomeEpoch: epoch, MaxPendingBytes: o.backlogBytes}, nil
}

func (o *eventualMetaOptions) SourcePrincipal(cfg cluster.Config) (string, error) {
	identity, err := eventualMetaSourceIdentity(cfg)
	if err != nil {
		return "", err
	}
	return identity.Principal, nil
}

// RPCConfig uses only the dedicated Meta replication AK/SK. MetaNodeID pins the
// authenticated server identity; the target replica ID is checked by the stream.
func (o *eventualMetaOptions) RPCConfig(cfg cluster.Config) (cluster.RPCClientConfig, error) {
	if _, err := eventualMetaSourceIdentity(cfg); err != nil {
		return cluster.RPCClientConfig{}, err
	}
	return cluster.RPCClientConfig{ClusterID: cfg.ClusterID, NodeID: cfg.MetaNodeID, AccessKeyID: cfg.ReplicaAccessKeyID, SecretAccessKey: cfg.ReplicaSecretAccessKey}, nil
}

func eventualMetaSourceIdentity(cfg cluster.Config) (cluster.Identity, error) {
	identity, found := cfg.Identities[cfg.ReplicaAccessKeyID]
	if cfg.Role != "meta" || cfg.ClusterID == "" || cfg.MetaNodeID == "" || cfg.ReplicaAccessKeyID == "" || len(cfg.ReplicaSecretAccessKey) < 32 || !found || identity.SecretAccessKey != cfg.ReplicaSecretAccessKey || !validEventualMetaID(identity.Principal) || !validEventualMetaToken(identity.Principal, 128) || identity.NamespaceID != "" || len(identity.Roles) != 1 || identity.Roles[0] != "meta" {
		return cluster.Identity{}, errors.New("eventual replication requires an exact, dedicated, unscoped Meta replica AK/SK identity")
	}
	if cfg.ReplicaID != "" && cfg.ReplicaID != identity.Principal {
		return cluster.Identity{}, errors.New("configured Meta replica ID contradicts the dedicated source principal")
	}
	return identity, nil
}

func validEventualMetaID(id string) bool {
	return id != "" && len(id) <= 128 && !strings.ContainsAny(id, "\x00/\\\r\n")
}

func validEventualMetaToken(value string, max int) bool {
	if value == "" || len(value) > max || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}
