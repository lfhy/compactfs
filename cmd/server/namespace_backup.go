package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterbackup "github.com/lfhy/compactfs/fs/cluster/backup"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/namespace"
	"github.com/lfhy/compactfs/utils"

	lfhflag "github.com/lfhy/flag"
)

type namespaceBackupCommand struct {
	gatewayOptions                                                                                 conf.GatewayOptions
	action, config, server, prefix, key, directory, members, outputConfig                          string
	namespace, namespaceID, currentDirectory, currentNamespace, currentPlacement, currentAuthority string
	nodeID, peerNodeID, incarnation                                                                string
	epoch                                                                                          uint64
	retention, maxMutationBytes                                                                    int
	all                                                                                            bool
	timeout                                                                                        time.Duration
	backend                                                                                        storage.BackendConfig
}

func (c *namespaceBackupCommand) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("server namespace-backup 需要create/list/restore")
	}
	c.action, args = args[0], args[1:]
	if c.action != "create" && c.action != "list" && c.action != "restore" {
		return errors.New("namespace-backup 子命令为create/list/restore")
	}
	f := lfhflag.NewFlagSet("compactfs server namespace-backup "+c.action, lfhflag.ContinueOnError)
	configPath, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f.ConfigFile(configPath).Name("config").Alias("c")
	c.backend.Flags(f, "cluster.backup", "")
	f.StringVar(&c.config, "cluster-config", "", "create使用admin.json，restore使用当前Meta角色配置")
	f.StringVar(&c.server, "server", "", "在线Meta/Gateway URL，默认-gw")
	f.StringVar(&c.prefix, "prefix", clusterbackup.DefaultPrefix, "独立备份backend的对象前缀")
	f.StringVar(&c.namespace, "namespace", "", "备份/list空间名称，空或root为默认")
	f.StringVar(&c.namespaceID, "namespace-id", "", "按不可变空间ID选择，不能与非空namespace并用")
	f.BoolVar(&c.all, "all", false, "list列出全部单namespace备份")
	f.StringVar(&c.key, "key", "", "restore选定的单namespace manifest key")
	f.StringVar(&c.directory, "directory", "", "全新恢复输出目录，不覆盖当前集群")
	f.StringVar(&c.currentDirectory, "current-directory", "", "已停止Meta/导出的当前状态目录，含namespace.db、placement.db、authority/authority.db")
	f.StringVar(&c.currentNamespace, "current-namespace", "", "覆盖当前namespace DB路径")
	f.StringVar(&c.currentPlacement, "current-placement", "", "覆盖当前placement DB路径")
	f.StringVar(&c.currentAuthority, "current-authority", "", "覆盖当前authority.db路径")
	f.StringVar(&c.members, "members", "", "恢复校验Data的node_id/storage_incarnation/endpoints JSON")
	f.StringVar(&c.outputConfig, "output-config", "", "匹配恢复代数的新Meta角色配置，拒绝覆盖")
	f.StringVar(&c.nodeID, "node-id", "", "恢复后的物理Meta ID")
	f.StringVar(&c.peerNodeID, "peer-node-id", "", "恢复后的standby物理Meta ID")
	f.StringVar(&c.incarnation, "new-incarnation", "", "明确的新incarnation，留空随机")
	f.Uint64Var(&c.epoch, "new-epoch", 0, "必须高于当前集群，默认当前epoch+1")
	f.IntVar(&c.retention, "retention", 7, "每个空间独立保留的备份数")
	f.IntVar(&c.maxMutationBytes, "max-mutation-bytes", 64<<20, "恢复WAL内存批次上限，最大256MiB")
	f.DurationVar(&c.timeout, "timeout", 30*time.Minute, "完整备份/恢复超时")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 || c.retention < 1 || c.timeout <= 0 || c.maxMutationBytes < 1024 || c.maxMutationBytes > 256<<20 {
		return errors.New("namespace-backup参数或大小/超时边界无效")
	}
	if c.namespace != "" && c.namespaceID != "" {
		return errors.New("namespace与namespace-id不能并用")
	}
	if err := c.backend.Validate(); err != nil {
		return err
	}
	if c.backend.Kind != "local" && c.backend.Kind != "s3" {
		return errors.New("namespace备份需要独立持久local或s3 backend")
	}
	if c.action == "create" && c.config == "" {
		return errors.New("create需要--cluster-config admin.json")
	}
	if c.action == "restore" {
		if c.currentDirectory != "" {
			if c.currentNamespace == "" {
				c.currentNamespace = filepath.Join(c.currentDirectory, "namespace.db")
			}
			if c.currentPlacement == "" {
				c.currentPlacement = filepath.Join(c.currentDirectory, "placement.db")
			}
			if c.currentAuthority == "" {
				c.currentAuthority = filepath.Join(c.currentDirectory, "authority", "authority.db")
			}
		}
		if c.config == "" || c.key == "" || c.directory == "" || c.members == "" || c.outputConfig == "" || c.currentNamespace == "" || c.currentPlacement == "" || c.currentAuthority == "" || c.nodeID == "" || c.peerNodeID == "" || c.nodeID == c.peerNodeID {
			return errors.New("restore需要当前Meta配置、--key、全新--directory、--members、--output-config、独立node/peer ID和完整当前三库路径")
		}
	}
	return nil
}
func (c *namespaceBackupCommand) Run(...string) error {
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(life, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}
func (c *namespaceBackupCommand) run(ctx context.Context, out io.Writer) error {
	if c.action == "create" {
		cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
		if err != nil {
			return err
		}
		if cfg.Role != "admin" {
			return errors.New("namespace备份需要admin角色")
		}
		endpoint := c.server
		if endpoint == "" {
			endpoint = c.gatewayOptions.Gateway
		}
		if endpoint == "" {
			endpoint = conf.DefaultGatewayURL
		}
		endpoint, err = clusterruntime.ControlEndpoint(endpoint)
		if err != nil {
			return err
		}
		rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
		if err != nil {
			return err
		}
		defer rpc.Close()
		request := namespaceBackupRequest{clusterBackupRequest: clusterBackupRequest{BackendType: c.backend.Kind, BackendRoot: c.backend.Root, S3: c.backend.S3, Prefix: c.prefix, Retention: c.retention}, Namespace: c.namespace, NamespaceID: c.namespaceID}
		var summary clusterBackupSummary
		if err = rpc.Call(ctx, "backup.namespace.create", request, &summary); err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(summary)
	}
	backend, err := c.backend.Open(ctx)
	if err != nil {
		return err
	}
	store := clusterbackup.Store{Backend: backend, Prefix: c.prefix, Retention: c.retention}
	if c.action == "list" {
		infos, listErr := store.List(ctx)
		name, nameErr := namespace.CanonicalName(c.namespace)
		if nameErr != nil {
			return nameErr
		}
		for _, info := range infos {
			scope := info.Manifest.Header.Scope
			if scope == nil {
				continue
			}
			if !c.all && (c.namespaceID != "" && scope.ID != c.namespaceID || c.namespaceID == "" && scope.Name != name) {
				continue
			}
			if err = json.NewEncoder(out).Encode(backupSummary(info)); err != nil {
				return errors.Join(err, listErr)
			}
		}
		return listErr
	}
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "meta" || cfg.ReplicaID == "" {
		return errors.New("restore需要当前paired Meta角色与节点票据密钥")
	}
	if err = conf.CheckNewOutput(conf.ExpandUser(c.outputConfig)); err != nil {
		return err
	}
	unlock, err := utils.LockState(conf.ExpandUser(c.currentNamespace))
	if err != nil {
		return err
	}
	defer unlock()
	current, err := store.InspectCurrent(ctx, conf.ExpandUser(c.currentNamespace), conf.ExpandUser(c.currentPlacement), conf.ExpandUser(c.currentAuthority))
	if err != nil {
		return err
	}
	if current.Header.ClusterID != cfg.ClusterID || current.Header.Epoch != cfg.AuthEpoch || current.Header.Incarnation != cfg.Incarnation {
		return errors.New("Meta配置与当前三库的cluster/epoch/incarnation不一致")
	}
	members, err := readBackupMembers(conf.ExpandUser(c.members))
	if err != nil {
		return err
	}
	authority, err := cfg.Authority()
	if err != nil {
		return err
	}
	client, err := clusterdata.NewClient(clusterdata.ClientConfig{Authorize: authorizeDataClient(authority), VerifyResponse: verifyDataResponse(authority)})
	if err != nil {
		return err
	}
	defer client.Close()
	result, err := store.RestoreNamespace(ctx, c.key, conf.ExpandUser(c.directory), clusterbackup.NamespaceRestoreOptions{Current: current, Authority: clustermeta.RestoreOptions{NodeID: c.nodeID, PeerNodeID: c.peerNodeID, Role: clustermeta.Leader, Incarnation: c.incarnation, Epoch: c.epoch}, VerifyObject: backupObjectVerifier(client, members), MaxMutationBytes: c.maxMutationBytes})
	if err != nil {
		return err
	}
	if len(result.Header.Namespaces) > 0 {
		cfg.MultiUser = true
		cfg.Namespaces = make(map[string]string, len(result.Header.Namespaces))
		for _, ns := range result.Header.Namespaces {
			cfg.Namespaces[ns.Name] = ns.ID
		}
	}
	cfg, err = recoveryClusterConfig(cfg, members, c.nodeID, c.peerNodeID, "leader", result.Authority.Incarnation, result.Authority.Epoch)
	if err != nil {
		return err
	}
	body, err := clusterruntime.MarshalConfig(cfg)
	if err != nil {
		return err
	}
	if err = conf.WriteNew(conf.ExpandUser(c.outputConfig), body); err != nil {
		return fmt.Errorf("namespace恢复目录已完整发布，但新角色配置未保存: %w", err)
	}
	return json.NewEncoder(out).Encode(result)
}

type namespaceBackupRequest struct {
	clusterBackupRequest
	Namespace   string `json:"namespace"`
	NamespaceID string `json:"namespace_id"`
}

// newNamespaceBackupHandler wraps the full handler; source is the same
// quiesced, protected, coordinated source used by ordinary cluster backups.
func newNamespaceBackupHandler(source clusterbackup.Source, clusterID string, next cluster.RPCHandler, protections ...*backupProtectionManager) cluster.RPCHandler {
	gate := make(chan struct{}, 1)
	return func(ctx context.Context, p cluster.Principal, method string, raw json.RawMessage) (any, error) {
		if method != "backup.namespace.create" {
			if next != nil {
				return next(ctx, p, method, raw)
			}
			return nil, cluster.Error(cluster.CodeNotFound, "unknown backup method")
		}
		admin := false
		for _, role := range p.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "namespace backup requires admin")
		}
		var request namespaceBackupRequest
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil {
			return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
		}
		if decoder.Decode(new(any)) != io.EOF {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "exactly one namespace backup request required")
		}
		if request.Namespace != "" && request.NamespaceID != "" || request.Retention < 1 || strings.TrimSpace(request.Prefix) == "" {
			return nil, cluster.Error(cluster.CodeInvalidArgument, "namespace selection, prefix and retention invalid")
		}
		name, err := namespace.CanonicalName(request.Namespace)
		if err != nil {
			return nil, err
		}
		options := storage.BackendConfig{Kind: request.BackendType, Root: request.BackendRoot, S3: request.S3}
		if err = options.Validate(); err != nil {
			return nil, err
		}
		if options.Kind != "local" && options.Kind != "s3" {
			return nil, errors.New("namespace backup requires local or s3")
		}
		select {
		case gate <- struct{}{}:
			defer func() { <-gate }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		backend, err := options.Open(ctx)
		if err != nil {
			return nil, err
		}
		selected := clusterbackup.SourceFunc(func(ctx context.Context, directory string) (clusterbackup.Checkpoint, error) {
			checkpoint, err := source.Capture(ctx, directory)
			if err != nil {
				return checkpoint, err
			}
			id := request.NamespaceID
			if id == "" {
				found := false
				if len(checkpoint.Header.Namespaces) == 0 && name == "" {
					found = true
				}
				for _, namespace := range checkpoint.Header.Namespaces {
					if namespace.Name == name {
						id = namespace.ID
						found = true
						break
					}
				}
				if !found {
					return checkpoint, errors.New("namespace not registered")
				}
			}
			captured := clusterbackup.SourceFunc(func(context.Context, string) (clusterbackup.Checkpoint, error) { return checkpoint, nil })
			return clusterbackup.NamespaceSource(captured, id).Capture(ctx, directory)
		})
		store := clusterbackup.Store{Backend: backend, Prefix: request.Prefix, Retention: request.Retention, ClusterID: clusterID}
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
		info, err := store.Create(ctx, selected)
		if err != nil {
			return nil, err
		}
		return backupSummary(info), nil
	}
}
