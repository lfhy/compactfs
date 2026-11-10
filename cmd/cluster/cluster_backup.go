package clustercli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterbackup"
	"github.com/lfhy/compactfs/fs/clusterdata"
	"github.com/lfhy/compactfs/fs/clusterfs"
	"github.com/lfhy/compactfs/fs/clustermeta"
	"github.com/lfhy/compactfs/fs/clusterstore"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

type clusterBackupCommand struct {
	gatewayOptions                                                                             cmdconfig.GatewayOptions
	action, config, server, prefix, clusterID, volumeID, key, directory, members, outputConfig string
	nodeID, peerNodeID, incarnation, role                                                      string
	epoch                                                                                      uint64
	retention                                                                                  int
	timeout                                                                                    time.Duration
	backend                                                                                    storage.BackendConfig
}

func (c *clusterBackupCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server backup 需要 create、list 或 restore")
	}
	c.action, args = args[0], args[1:]
	if c.action != "create" && c.action != "list" && c.action != "restore" {
		return errors.New("server backup 子命令为 create、list、restore")
	}
	f := lfhflag.NewFlagSet("compactfs server backup "+c.action, lfhflag.ContinueOnError)
	c.backend.Flags(f, "cluster.backup", "")
	f.StringVar(&c.config, "cluster-config", "", "create 使用 admin.json；restore 使用原 Meta 角色密钥")
	f.StringVar(&c.server, "server", "", "在线备份的 Meta/Gateway URL；默认角色配置中的 meta_server")
	f.StringVar(&c.prefix, "prefix", clusterbackup.DefaultPrefix, "独立备份 backend 的对象前缀")
	f.StringVar(&c.clusterID, "cluster-id", "", "可选集群过滤")
	f.StringVar(&c.volumeID, "volume-id", "", "可选卷过滤")
	f.StringVar(&c.key, "key", "", "restore 使用 list 返回的 manifest key")
	f.StringVar(&c.directory, "directory", "", "恢复到全新目录，拒绝覆盖")
	f.StringVar(&c.outputConfig, "output-config", "", "写入匹配恢复后 incarnation/epoch 的全新 Meta 角色配置")
	f.StringVar(&c.members, "members", "", "恢复依赖的 Data 节点 JSON 数组，含 node_id/storage_incarnation/endpoints")
	f.StringVar(&c.nodeID, "node-id", "", "恢复后的物理 Meta replica ID")
	f.StringVar(&c.peerNodeID, "peer-node-id", "", "恢复后的对端物理 Meta replica ID")
	f.StringVar(&c.incarnation, "new-incarnation", "", "恢复后的新 incarnation；默认随机")
	f.Uint64Var(&c.epoch, "new-epoch", 0, "恢复后的更高 epoch；默认备份 epoch + 1")
	f.StringVar(&c.role, "role", "leader", "恢复后的 authority 角色：leader 或 follower")
	f.IntVar(&c.retention, "retention", 7, "每个卷保留的完整备份数")
	f.DurationVar(&c.timeout, "timeout", 30*time.Minute, "整个备份/恢复的超时")
	if err := f.Parse(args); err != nil {
		return err
	}
	if c.action == "create" && c.server == "" && c.gatewayOptions.Explicit {
		c.server = c.gatewayOptions.Gateway
	}
	if len(f.Args()) != 0 {
		return errors.New("server backup 不接受位置参数")
	}
	if err := c.backend.Validate(); err != nil {
		return err
	}
	if c.backend.Kind != "local" && c.backend.Kind != "s3" {
		return errors.New("集群备份需要独立持久 local 或 s3 backend")
	}
	if c.retention < 1 || c.timeout <= 0 {
		return errors.New("retention 与 timeout 必须为正数")
	}
	if c.action == "create" && c.config == "" {
		return errors.New("在线备份需要 --cluster-config admin.json")
	}
	if c.action == "restore" && (c.config == "" || c.key == "" || c.directory == "" || c.members == "" || c.outputConfig == "" || c.nodeID == "" || c.peerNodeID == "" || c.nodeID == c.peerNodeID || c.role != "leader" && c.role != "follower") {
		return errors.New("restore 需要 --cluster-config 原meta.json、--key、--directory、--output-config、--members、--node-id、--peer-node-id 和有效 --role")
	}
	return nil
}

type clusterBackupRequest struct {
	BackendType string           `json:"backend_type"`
	BackendRoot string           `json:"backend_root"`
	S3          backend.S3Config `json:"s3"`
	Prefix      string           `json:"prefix"`
	Retention   int              `json:"retention"`
}

type clusterBackupSummary struct {
	Key     string               `json:"key"`
	XXH3    string               `json:"xxh3_128"`
	Created time.Time            `json:"created"`
	Header  clusterbackup.Header `json:"header"`
	Objects int                  `json:"objects"`
}

func backupSummary(info clusterbackup.Info) clusterBackupSummary {
	return clusterBackupSummary{Key: info.Key, XXH3: info.XXH3, Created: info.Manifest.Created, Header: info.Manifest.Header, Objects: len(info.Manifest.Objects)}
}

func (c *clusterBackupCommand) Run(...string) error {
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(life, c.timeout)
	defer cancel()
	if c.action == "create" {
		cfg, err := cluster.LoadConfig(cmdconfig.ExpandUser(c.config))
		if err != nil {
			return err
		}
		if cfg.Role != "admin" {
			return errors.New("在线集群备份需要 admin 角色")
		}
		endpoint := c.server
		if endpoint == "" {
			endpoint = cfg.MetaServer
		}
		endpoint, err = clusterControlEndpoint(endpoint)
		if err != nil {
			return err
		}
		rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
		if err != nil {
			return err
		}
		defer rpc.Close()
		request := clusterBackupRequest{BackendType: c.backend.Kind, BackendRoot: c.backend.Root, S3: c.backend.S3, Prefix: c.prefix, Retention: c.retention}
		var summary clusterBackupSummary
		if err := rpc.Call(ctx, "backup.create", request, &summary); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(summary)
	}
	b, err := c.backend.Open(ctx)
	if err != nil {
		return err
	}
	store := clusterbackup.Store{Backend: b, Prefix: c.prefix, ClusterID: c.clusterID, VolumeID: c.volumeID, Retention: c.retention}
	if c.action == "list" {
		infos, listErr := store.List(ctx)
		for _, info := range infos {
			if err := json.NewEncoder(os.Stdout).Encode(backupSummary(info)); err != nil {
				return errors.Join(listErr, err)
			}
		}
		return listErr
	}
	cfg, err := cluster.LoadConfig(cmdconfig.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "meta" || cfg.ReplicaID == "" || cfg.AuthorityRole == "" && cfg.Consensus == nil {
		return errors.New("离线恢复校验 Data 对象需要原 Meta 成员配置与节点密钥")
	}
	output := cmdconfig.ExpandUser(c.outputConfig)
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return fmt.Errorf("restore refuses existing output config: %w", err)
	}
	members, err := readBackupMembers(cmdconfig.ExpandUser(c.members))
	if err != nil {
		return err
	}
	auth, err := cfg.Authority()
	if err != nil {
		return err
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClient(auth), VerifyResponse: verifyDataResponse(auth)})
	if err != nil {
		return err
	}
	defer client.Close()
	result, err := store.Restore(ctx, c.key, cmdconfig.ExpandUser(c.directory), clusterbackup.RestoreOptions{Authority: clustermeta.RestoreOptions{NodeID: c.nodeID, PeerNodeID: c.peerNodeID, Role: clustermeta.Role(c.role), Incarnation: c.incarnation, Epoch: c.epoch}, VerifyObject: backupObjectVerifier(client, members)})
	if err != nil {
		return err
	}
	if len(result.Source.Namespaces) > 0 {
		cfg.MultiUser = true
		cfg.Namespaces = make(map[string]string, len(result.Source.Namespaces))
		for _, ns := range result.Source.Namespaces {
			cfg.Namespaces[ns.Name] = ns.ID
		}
	}
	cfg, err = recoveryClusterConfig(cfg, members, c.nodeID, c.peerNodeID, c.role, result.Authority.Incarnation, result.Authority.Epoch)
	if err != nil {
		return err
	}
	data, err := jsonMarshalClusterConfig(cfg)
	if err != nil {
		return err
	}
	if err := cmdconfig.WriteNew(output, data); err != nil {
		return fmt.Errorf("backup restored at %s but recovery config was not published: %w", c.directory, err)
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

func clusterControlEndpoint(base string) (string, error) {
	base, err := cmdconfig.NormalizeBaseURL(base, false)
	if err != nil {
		return "", err
	}
	if !strings.HasSuffix(base, "/v1/control") {
		base += "/v1/control"
	}
	return base, nil
}

func recoveryClusterConfig(cfg cluster.Config, members []clusterstore.Member, nodeID, peerID, role, incarnation string, epoch uint64) (cluster.Config, error) {
	if cfg.Consensus != nil {
		// Raft's physical membership and transport identities survive the data
		// recovery. raft-init --journal separately provisions the new group;
		// paired restore IDs and roles must not leak into its service identity.
		cfg.AuthEpoch, cfg.Incarnation = epoch, incarnation
		cfg.AuthorityRole, cfg.PeerReplicaID, cfg.PeerServer = "", "", ""
		cfg.DataNodeIDs = nil
		for _, member := range members {
			cfg.DataNodeIDs = append(cfg.DataNodeIDs, member.NodeID)
		}
		if err := cfg.Validate(); err != nil {
			return cluster.Config{}, fmt.Errorf("restored metadata does not form a valid Raft Meta config: %w", err)
		}
		return cfg, nil
	}
	identities := make(map[string]cluster.Identity, len(cfg.Identities))
	for key, identity := range cfg.Identities {
		switch identity.Principal {
		case cfg.ReplicaID:
			identity.Principal = nodeID
		case cfg.PeerReplicaID:
			identity.Principal = peerID
		}
		identities[key] = identity
	}
	cfg.Identities = identities
	cfg.Incarnation = incarnation
	cfg.AuthEpoch = epoch
	cfg.ReplicaID = nodeID
	cfg.PeerReplicaID = peerID
	cfg.AuthorityRole = role
	cfg.DataNodeIDs = nil
	for _, member := range members {
		cfg.DataNodeIDs = append(cfg.DataNodeIDs, member.NodeID)
	}
	if err := cfg.Validate(); err != nil {
		return cluster.Config{}, fmt.Errorf("restored authority metadata does not form a valid Meta config: %w", err)
	}
	return cfg, nil
}

func readBackupMembers(filename string) ([]clusterstore.Member, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 1<<20))
	d.DisallowUnknownFields()
	var members []clusterstore.Member
	if err := d.Decode(&members); err != nil {
		return nil, err
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return nil, errors.New("Data members 必须是一个 JSON 数组")
	}
	if len(members) < clusterstore.Replicas || len(members) > 256 {
		return nil, errors.New("恢复至少需要三个 Data member")
	}
	seen := map[string]bool{}
	for _, member := range members {
		if member.NodeID == "" || member.StorageIncarnation == "" || seen[member.NodeID] || len(member.Endpoints) < 1 || len(member.Endpoints) > 2 {
			return nil, errors.New("无效或重复 Data member")
		}
		seen[member.NodeID] = true
		for _, endpoint := range member.Endpoints {
			if _, err := cmdconfig.NormalizeBaseURL(endpoint, false); err != nil {
				return nil, err
			}
		}
	}
	return members, nil
}

func backupObjectVerifier(client *clusterdata.Client, members []clusterstore.Member) func(context.Context, clusterbackup.ObjectRoot) error {
	return func(ctx context.Context, root clusterbackup.ObjectRoot) error {
		var failures []error
		available := make([]clusterstore.Member, 0, len(root.Record.Replicas))
		for _, replica := range root.Record.Replicas {
			for _, member := range members {
				if member.NodeID != replica.NodeID || member.StorageIncarnation != replica.StorageIncarnation {
					continue
				}
				available = append(available, member)
				break
			}
		}
		if len(available) != len(root.Record.Replicas) {
			return errors.New("备份依赖的 Data 节点和 storage incarnation 不可发现")
		}
		d := root.Record.Descriptor
		for _, member := range available {
			encoded, err := client.Get(ctx, clusterdata.Node{NodeID: member.NodeID, Endpoints: member.Endpoints}, clusterdata.Transfer{NodeID: member.NodeID, StorageIncarnation: member.StorageIncarnation, Descriptor: d})
			if err == nil {
				_, err = chunk.DecodeVerified(ctx, chunk.Ref{Hash: d.RawHash, RawSize: d.RawSize, StoredSize: d.EncodedSize, Codec: d.Codec}, encoded)
			}
			if err == nil {
				return nil
			}
			failures = append(failures, err)
		}
		return errors.Join(failures...)
	}
}

// The caller's file quiesce gate drains raw staging before entering the common
// authority barrier. Returning releases both gates before backup uploads begin.
func newClusterBackupSource(files *clusterfs.Server, authority *clustermeta.Authority, namespace meta.Snapshotter, placement *clusterstore.Store, volumeID string, format fsformat.Volume, namespaces ...clusterbackup.Namespace) clusterbackup.Source {
	capture := clusterbackup.CaptureConfig{Authority: authority, Namespace: namespace, Placement: placement, VolumeID: volumeID, Format: format, Namespaces: namespaces}
	return clusterbackup.SourceFunc(func(ctx context.Context, dir string) (result clusterbackup.Checkpoint, err error) {
		if files == nil {
			return result, errors.New("file server quiesce gate required")
		}
		err = files.Quiesce(ctx, func() error { result, err = capture.Capture(ctx, dir); return err })
		return result, err
	})
}

func newClusterBackupHandler(source clusterbackup.Source, clusterID, volumeID string, protections ...*backupProtectionManager) cluster.RPCHandler {
	gate := make(chan struct{}, 1)
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		admin := false
		for _, role := range principal.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "backup requires admin role")
		}
		if method != "backup.create" {
			return nil, cluster.Error(cluster.CodeNotFound, "unknown backup method")
		}
		var request clusterBackupRequest
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		var extra any
		if decoder.Decode(&extra) != io.EOF {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one request required")
		}
		if strings.TrimSpace(request.Prefix) == "" || request.Retention < 1 {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "backup prefix and positive retention required")
		}
		options := storage.BackendConfig{Kind: request.BackendType, Root: request.BackendRoot, S3: request.S3}
		if err := options.Validate(); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if options.Kind != "local" && options.Kind != "s3" {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "backup requires independent local or s3 backend")
		}
		select {
		case gate <- struct{}{}:
			defer func() { <-gate }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		b, err := options.Open(ctx)
		if err != nil {
			return nil, err
		}
		store := clusterbackup.Store{Backend: b, Prefix: request.Prefix, Retention: request.Retention, ClusterID: clusterID, VolumeID: volumeID}
		if len(protections) > 0 && protections[0] != nil {
			identity, e := backupBackendIdentity(options)
			if e != nil {
				return nil, e
			}
			store.Hooks, err = protections[0].Hooks(store, identity)
			if err != nil {
				return nil, err
			}
		}
		info, err := store.Create(ctx, source)
		if err != nil {
			return nil, fmt.Errorf("coordinated backup: %w", err)
		}
		return backupSummary(info), nil
	}
}
