package clustercli

import (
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

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterauth"
	"github.com/lfhy/compactfs/fs/namespace"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// authManageCommand only parses, authenticates and publishes results. Durable
// identity mutations and their revision gates belong to clusterauth.
type authManageCommand struct {
	gatewayOptions                                                                                                     cmdconfig.GatewayOptions
	group, action, config, server, metaServer, namespace, namespaceID, name, principal, ak, out, input, state, expires string
	quota, cache, readCache                                                                                            int64
	workers, weight, maxInflight                                                                                       int
	reader, disabled, disabledSet, wait                                                                                bool
	timeout                                                                                                            time.Duration
}

func (c *authManageCommand) Init(args ...string) error {
	if len(args) < 2 {
		return errors.New("auth 管理需要 namespace/key/backup 与子命令")
	}
	c.group, c.action = args[0], args[1]
	args = args[2:]
	allowed := map[string]string{"namespace": " list create update disable ", "key": " list create disable delete rotate ", "backup": " create restore "}
	if !strings.Contains(allowed[c.group], " "+c.action+" ") {
		return errors.New("auth 管理子命令无效")
	}
	path, err := cmdconfig.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("compactfs auth "+c.group+" "+c.action, lfhflag.ContinueOnError)
	f.ConfigFile(path).Name("config").Alias("c")
	f.StringVar(&c.config, "cluster-config", "", "管理使用 admin.json；backup restore 使用匹配新代数的 auth.json")
	f.StringVar(&c.server, "server", "", "Auth/Gateway URL；默认 -gw")
	f.StringVar(&c.metaServer, "meta-server", "", "--wait 使用的 Meta/Gateway URL；默认 -gw")
	f.StringVar(&c.namespace, "namespace", "", "空间展示名；空或 root 为默认空间")
	f.StringVar(&c.namespaceID, "namespace-id", "", "使用不可变空间 ID，不能同时指定非空 --namespace")
	f.StringVar(&c.name, "name", "", "namespace create 的名称，或 update 的新名称")
	f.StringVar(&c.principal, "principal", "client", "新 AK 账号名，可在同空间重复")
	f.StringVar(&c.ak, "ak", "", "要禁用、删除或轮换的 AK")
	f.StringVar(&c.out, "out", "", "create/rotate 的新client/reader/admin配置，或 backup create 的新备份文件；0600且拒绝覆盖")
	f.StringVar(&c.input, "in", "", "backup restore 的完整 Auth 备份；恢复永久退休全部用户AK，需创建新AK")
	f.StringVar(&c.state, "state", "", "backup 使用的 Auth DB 路径；create 必须先停止 Auth，restore 必须新路径")
	f.StringVar(&c.expires, "expires", "", "新 AK 的 RFC3339 过期时间，留空不过期")
	f.Int64Var(&c.quota, "quota-bytes", -1, "空间配额；0 使用默认值，update 省略保持")
	f.Int64Var(&c.cache, "cache-bytes", -1, "空间写缓存预算；0 使用默认值")
	f.Int64Var(&c.readCache, "read-cache-bytes", -1, "空间读缓存预算；0 使用默认值")
	f.IntVar(&c.workers, "workers", -1, "空间 worker 数；0 使用默认值")
	f.IntVar(&c.weight, "weight", -1, "空间调度权重；0 使用默认值")
	f.IntVar(&c.maxInflight, "max-inflight", -1, "空间并发上限；0 使用默认值")
	f.BoolVar(&c.reader, "reader", false, "新 AK 只允许读取")
	f.BoolVar(&c.disabled, "disabled", false, "namespace update 设置停用状态，可显式 false 恢复")
	f.BoolVar(&c.wait, "wait", false, "撤销后等待所有配置 Data 和在线 compute 的持久 ACK")
	f.DurationVar(&c.timeout, "timeout", 30*time.Second, "完整管理请求超时，备份较大时可提高")
	if err := f.Parse(args); err != nil {
		return err
	}
	f.Visit(func(flag *lfhflag.Flag) {
		if flag.Name == "disabled" {
			c.disabledSet = true
		}
	})
	if len(f.Args()) != 0 {
		return errors.New("auth 管理不接受位置参数，请使用 --name、--namespace 或 --ak")
	}
	if c.timeout <= 0 || c.quota < -1 || c.cache < -1 || c.readCache < -1 || c.workers < -1 || c.weight < -1 || c.maxInflight < -1 {
		return errors.New("timeout 必须为正数，资源参数不能小于0")
	}
	if c.namespaceID != "" && c.namespace != "" {
		return errors.New("--namespace 与 --namespace-id 不能同时指定")
	}
	if c.group == "backup" {
		if c.wait {
			return errors.New("backup 不接受 --wait")
		}
		if c.state == "" || c.action == "create" && c.out == "" || c.action == "restore" && (c.input == "" || c.config == "") {
			return errors.New("backup create 需要 --state 和 --out；restore 需要 --state 新路径、--in 和 --cluster-config 新代数auth.json")
		}
		return nil
	}
	if c.config == "" {
		return errors.New("auth 管理需要 --cluster-config admin.json")
	}
	if c.group == "namespace" && c.action == "create" && c.name == "" {
		return errors.New("namespace create 需要 --name")
	}
	if c.group == "key" {
		if (c.action == "disable" || c.action == "delete" || c.action == "rotate") && c.ak == "" {
			return errors.New("key 操作需要 --ak")
		}
		if (c.action == "create" || c.action == "rotate") && c.out == "" {
			return errors.New("key create/rotate 需要 --out 写入新客户端凭据")
		}
	}
	if c.wait && !(c.group == "key" && (c.action == "disable" || c.action == "delete" || c.action == "rotate") || c.group == "namespace" && (c.action == "disable" || c.action == "update")) {
		return errors.New("--wait 仅用于撤销、轮换或空间状态更新")
	}
	return nil
}

func (c *authManageCommand) Run(...string) error {
	life, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(life, c.timeout)
	defer cancel()
	return c.run(ctx, os.Stdout)
}

func (c *authManageCommand) run(ctx context.Context, out io.Writer) error {
	if c.group == "backup" {
		return c.backup(ctx, out)
	}
	cfg, err := cluster.LoadConfig(cmdconfig.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("auth 管理需要 admin 角色")
	}
	server := c.server
	if server == "" {
		server = c.gatewayOptions.Gateway
	}
	if server == "" {
		server = cmdconfig.DefaultGatewayURL
	}
	server, err = clusterGatewayURL(server)
	if err != nil {
		return err
	}
	timeout := c.timeout
	if timeout > time.Minute {
		timeout = time.Minute
	}
	client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: server, RPC: cfg.RPCConfig(), Epoch: cfg.AuthEpoch, Incarnation: cfg.Incarnation, Timeout: timeout})
	if err != nil {
		return err
	}
	defer client.Close()
	if c.out != "" {
		if err := authNewOutput(cmdconfig.ExpandUser(c.out)); err != nil {
			return err
		}
	}
	encode := func(value any) error { return json.NewEncoder(out).Encode(value) }
	var result any
	if c.group == "namespace" && c.action == "list" {
		result, err = client.Catalog(ctx)
	} else if c.group == "namespace" && c.action == "create" {
		p := c.policy(clusterauth.NamespacePolicy{Name: c.name})
		result, err = client.CreateNamespace(ctx, p)
	} else if c.group == "key" && (c.action == "disable" || c.action == "delete" || c.action == "rotate") {
		switch c.action {
		case "disable":
			err = client.DisableKey(ctx, c.ak)
			result = map[string]any{"access_key_id": c.ak, "disabled": true}
		case "delete":
			err = client.DeleteKey(ctx, c.ak)
			result = map[string]any{"access_key_id": c.ak, "deleted": true}
		case "rotate":
			info, lookupErr := authRotatableKey(ctx, client, c.ak)
			if lookupErr != nil {
				return lookupErr
			}
			var created clusterauth.CreatedCredential
			if info.Roles[0] == "admin" {
				created, err = client.CreateKey(ctx, clusterauth.KeyRequest{Principal: info.Principal, Roles: []string{"admin"}, Expires: info.Expires})
			} else {
				created, err = client.RotateKey(ctx, c.ak)
			}
			if err == nil {
				result, err = c.publishKey(ctx, client, cfg, created)
			}
			if err == nil && info.Roles[0] == "admin" {
				if err = client.DisableKey(ctx, c.ak); err != nil {
					return fmt.Errorf("新admin配置已保存到%s；旧AK尚未确认禁用: %w", cmdconfig.ExpandUser(c.out), err)
				}
				if c.ak == cfg.AccessKeyID {
					cfg, err = cluster.LoadConfig(cmdconfig.ExpandUser(c.out))
				}
			}
		}
	} else {
		var catalog []clusterauth.NamespacePolicy
		catalog, err = client.Catalog(ctx)
		if err != nil {
			return err
		}
		var p clusterauth.NamespacePolicy
		p, err = c.resolve(catalog)
		if err != nil {
			return err
		}
		if c.group == "namespace" {
			if c.action == "disable" {
				err = client.DisableNamespace(ctx, p.ID)
				result = map[string]any{"id": p.ID, "disabled": true}
			} else {
				p = c.policy(p)
				if c.name != "" {
					p.Name = c.name
				}
				result, err = client.UpdateNamespace(ctx, p)
			}
		} else if c.action == "list" {
			result, err = client.ListKeys(ctx, p.ID)
		} else {
			role := "client"
			if c.reader {
				role = "reader"
			}
			var expires time.Time
			if c.expires != "" {
				expires, err = time.Parse(time.RFC3339, c.expires)
				if err != nil {
					return err
				}
			}
			var created clusterauth.CreatedCredential
			created, err = client.CreateKey(ctx, clusterauth.KeyRequest{NamespaceID: p.ID, Principal: c.principal, Roles: []string{role}, Expires: expires})
			if err == nil {
				result, err = c.publishKey(ctx, client, cfg, created)
			}
		}
	}
	if err != nil {
		return err
	}
	if c.wait {
		if err := c.waitRevocations(ctx, cfg); err != nil {
			return fmt.Errorf("Auth 已提交；撤销门禁尚未全部确认: %w", err)
		}
	}
	return encode(result)
}

func authRotatableKey(ctx context.Context, client *clusterauth.Client, ak string) (clusterauth.CredentialInfo, error) {
	catalog, err := client.Catalog(ctx)
	if err != nil {
		return clusterauth.CredentialInfo{}, err
	}
	for _, namespace := range catalog {
		keys, err := client.ListKeys(ctx, namespace.ID)
		if err != nil {
			return clusterauth.CredentialInfo{}, err
		}
		for _, key := range keys {
			if key.AccessKeyID == ak {
				if len(key.Roles) != 1 || key.Roles[0] != "client" && key.Roles[0] != "reader" && key.Roles[0] != "admin" {
					return clusterauth.CredentialInfo{}, errors.New("CLI key rotate仅支持client/reader/admin，服务AK需按角色维护")
				}
				if key.Disabled || key.Retired {
					return clusterauth.CredentialInfo{}, errors.New("禁用或退休AK不能轮换，须创建新AK")
				}
				return key, nil
			}
		}
	}
	return clusterauth.CredentialInfo{}, errors.New("待轮换AK不存在")
}

func (c *authManageCommand) policy(p clusterauth.NamespacePolicy) clusterauth.NamespacePolicy {
	if c.quota >= 0 {
		p.QuotaBytes = c.quota
	}
	if c.cache >= 0 {
		p.CacheBytes = c.cache
	}
	if c.readCache >= 0 {
		p.ReadCacheBytes = c.readCache
	}
	if c.workers >= 0 {
		p.Workers = c.workers
	}
	if c.weight >= 0 {
		p.Weight = c.weight
	}
	if c.maxInflight >= 0 {
		p.MaxInflight = c.maxInflight
	}
	if c.disabledSet {
		p.Disabled = c.disabled
	}
	return p
}
func (c *authManageCommand) resolve(catalog []clusterauth.NamespacePolicy) (clusterauth.NamespacePolicy, error) {
	name, err := namespace.CanonicalName(c.namespace)
	if err != nil {
		return clusterauth.NamespacePolicy{}, err
	}
	for _, p := range catalog {
		if c.namespaceID != "" && p.ID == c.namespaceID || c.namespaceID == "" && p.Name == name {
			return p, nil
		}
	}
	return clusterauth.NamespacePolicy{}, errors.New("namespace 未登记")
}
func (c *authManageCommand) publishKey(ctx context.Context, client *clusterauth.Client, admin cluster.Config, key clusterauth.CreatedCredential) (any, error) {
	catalog, err := client.Catalog(ctx)
	if err == nil {
		if len(key.Roles) != 1 || key.Roles[0] != "client" && key.Roles[0] != "reader" && key.Roles[0] != "admin" {
			return nil, errors.New("CLI 只导出client/reader/admin配置，不能轮换服务AK")
		}
		role := key.Roles[0]
		cfg := cluster.Config{Version: admin.Version, Role: role, ClusterID: admin.ClusterID, MetaNodeID: admin.MetaNodeID, MetaServer: admin.MetaServer, AuthEpoch: admin.AuthEpoch, Incarnation: admin.Incarnation, MultiUser: admin.MultiUser || len(catalog) > 1, NamespaceID: key.NamespaceID, AccessKeyID: key.AccessKeyID, SecretAccessKey: key.SecretAccessKey}
		if cfg.MultiUser {
			cfg.Namespaces = make(map[string]string, len(catalog))
			for _, p := range catalog {
				cfg.Namespaces[p.Name] = p.ID
			}
		}
		var body []byte
		body, err = jsonMarshalClusterConfig(cfg)
		if err == nil {
			err = cmdconfig.WriteNew(cmdconfig.ExpandUser(c.out), body)
		}
	}
	if err != nil {
		// No usable SK was delivered. Revoke the generated AK without printing it or
		// its secret; the operator may inspect key list if transport is unavailable.
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		return nil, errors.Join(fmt.Errorf("新凭据未保存（AK %s）: %w", key.AccessKeyID, err), client.DeleteKey(cleanup, key.AccessKeyID))
	}
	return map[string]any{"access_key_id": key.AccessKeyID, "namespace_id": key.NamespaceID, "out": cmdconfig.ExpandUser(c.out)}, nil
}
func (c *authManageCommand) waitRevocations(ctx context.Context, cfg cluster.Config) error {
	server := c.metaServer
	if server == "" {
		server = c.gatewayOptions.Gateway
	}
	if server == "" {
		server = cmdconfig.DefaultGatewayURL
	}
	endpoint, err := clusterControlEndpoint(server)
	if err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, cfg.RPCConfig())
	if err != nil {
		return err
	}
	defer rpc.Close()
	var reply json.RawMessage
	return rpc.Call(ctx, "authority.revocations.sync", struct{}{}, &reply)
}
func (c *authManageCommand) backup(ctx context.Context, out io.Writer) error {
	state := cmdconfig.ExpandUser(c.state)
	if c.action == "create" {
		if err := authNewOutput(cmdconfig.ExpandUser(c.out)); err != nil {
			return err
		}
		err := authWriteImage(cmdconfig.ExpandUser(c.out), func(w io.Writer) error { return clusterauth.SnapshotFile(ctx, state, w) })
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(map[string]string{"out": cmdconfig.ExpandUser(c.out), "state": state})
	}
	cfg, err := cluster.LoadConfig(cmdconfig.ExpandUser(c.config))
	if err != nil {
		return err
	}
	image, err := os.Open(cmdconfig.ExpandUser(c.input))
	if err != nil {
		return err
	}
	defer image.Close()
	if err := clusterauth.Restore(ctx, image, state, cfg); err != nil {
		return err
	}
	info, err := clusterauth.ReadRecoveryInfo(ctx, state)
	if err != nil {
		return fmt.Errorf("Auth已恢复但审计信息读取失败: %w", err)
	}
	return json.NewEncoder(out).Encode(map[string]any{"state": state, "epoch": cfg.AuthEpoch, "incarnation": cfg.Incarnation, "users_retired": true, "recovery": info, "fresh_ha_wal_required": true, "rotate_admin_credentials": true})
}
func authNewOutput(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return fmt.Errorf("拒绝覆盖输出: %w", err)
	}
	return nil
}
func authWriteImage(path string, write func(io.Writer) error) error {
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".compactfs-auth-backup-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if err = write(file); err == nil {
		err = file.Sync()
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		return err
	}
	if err := os.Link(file.Name(), path); err != nil {
		return err
	}
	return utils.SyncDir(filepath.Dir(path))
}
