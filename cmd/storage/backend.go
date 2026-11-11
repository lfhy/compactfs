package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	lfhflag "github.com/lfhy/flag"
)

// BackendConfig is shared by exports and offline maintenance. Explicit remote
// object backends never fall back to an unrelated local directory.
type BackendConfig struct {
	Kind       string
	Root       string
	S3         backend.S3Config
	SPDK       backend.SPDKConfig
	Array      backend.ArrayConfig
	arrayFlags *lfhflag.FlagSet
	arrayGroup string
}

func (o *BackendConfig) Flags(flags *lfhflag.FlagSet, storageGroup, defaultRoot string) {
	flags.StringConfigVar(&o.Kind, "backend-type", storageGroup, "backend_type", "local", "对象后端：local（disk）、s3、array、spdk 或 memory（测试）")
	flags.StringConfigVar(&o.Root, "backend", storageGroup, "backend", defaultRoot, "local backend 根目录，或 s3://bucket/prefix")
	SPDKFlags(flags, &o.SPDK, storageGroup+".spdk")
	group := storageGroup + ".s3"
	flags.StringConfigVar(&o.S3.URL, "s3-url", group, "url", "", "S3 位置：s3://bucket/prefix，可代替 bucket/prefix")
	flags.StringConfigVar(&o.S3.Bucket, "s3-bucket", group, "bucket", "", "预先创建的 S3 bucket")
	flags.StringConfigVar(&o.S3.Region, "s3-region", group, "region", "", "S3 region；默认使用 AWS 配置，未配置则 us-east-1")
	flags.StringConfigVar(&o.S3.Endpoint, "s3-endpoint", group, "endpoint", "", "可选 S3 兼容服务的 http(s) endpoint")
	flags.StringConfigVar(&o.S3.Prefix, "s3-prefix", group, "prefix", "", "bucket 内的对象命名空间前缀")
	flags.BoolConfigVar(&o.S3.UsePathStyle, "s3-path-style", group, "path_style", false, "使用 path-style S3 寻址，适用于部分兼容服务")
	flags.StringConfigVar(&o.S3.AddressingStyle, "s3-addressing-style", group, "addressing_style", "auto", "S3 寻址格式：auto、path 或 virtual")
	flags.StringConfigVar(&o.S3.AccessKeyID, "s3-access-key-id", group, "access_key_id", "", "可选 S3 AK；需与 secret-access-key 配对")
	flags.StringConfigVar(&o.S3.SecretAccessKey, "s3-secret-access-key", group, "secret_access_key", "", "可选 S3 SK；未配置时使用 AWS 凭据链")
	flags.StringConfigVar(&o.S3.SessionToken, "s3-session-token", group, "session_token", "", "可选临时凭据 session token")
	flags.StringConfigVar(&o.S3.TempDir, "s3-temp-dir", group, "temp_dir", "", "非 seek 上传流的临时目录；默认系统临时目录")
	o.arrayFlags, o.arrayGroup = flags, storageGroup+".array"
	group = o.arrayGroup
	flags.StringConfigVar(&o.Array.ID, "array-id", group, "id", "", "固定阵列 ID，setup 自动生成")
	flags.StringConfigVar(&o.Array.Level, "raid-level", group, "level", "raid1", "raid0/1/5/6/10/50/60 或 ec")
	flags.IntConfigVar(&o.Array.DataShards, "data-shards", group, "data_shards", 0, "EC 数据片数")
	flags.IntConfigVar(&o.Array.ParityShards, "parity-shards", group, "parity_shards", 0, "EC 校验片数")
	flags.IntConfigVar(&o.Array.GroupSize, "raid-group-size", group, "group_size", 0, "RAID50/60 每组成员数")
	flags.IntConfigVar(&o.Array.Parallel, "array-parallel", group, "parallel", 8, "阵列成员 I/O 并发上限")
	flags.StringConfigVar(&o.Array.TempDir, "array-temp-dir", group, "temp_dir", "", "阵列流式编码临时目录")
}

// SPDKFlags binds the same client options for volume configuration and setup's
// output schema. Parsing these flags never connects to or formats a device.
func SPDKFlags(flags *lfhflag.FlagSet, config *backend.SPDKConfig, group string) {
	flags.StringConfigVar(&config.Socket, "spdk-socket", group, "socket", "", "已启动 SPDK 对象服务的绝对 Unix socket 路径")
	flags.IntConfigVar(&config.MaxConns, "spdk-max-conns", group, "max_conns", 32, "SPDK 对象连接上限，1..1024；0 使用默认 32")
	flags.StringConfigVar(&config.ExpectedIdentity, "spdk-expected-identity", group, "expected_identity", "", "可选固定 SPDK 存储身份；不匹配时拒绝连接")
}

func (o *BackendConfig) Validate() error {
	o.Kind = strings.ToLower(strings.TrimSpace(o.Kind))
	switch o.Kind {
	case "", "disk":
		o.Kind = "local"
	case "local", "s3", "array", "spdk", "memory":
	default:
		return fmt.Errorf("未知 backend-type %q，可用 local、s3、array、spdk、memory", o.Kind)
	}
	if strings.HasPrefix(o.Root, "s3://") && o.Kind != "array" && o.Kind != "memory" && o.Kind != "spdk" {
		if o.S3.URL != "" && o.S3.URL != o.Root {
			return errors.New("backend S3 URI 与 s3-url 配置冲突")
		}
		o.Kind, o.S3.URL = "s3", o.Root
	}
	if o.Kind == "local" && o.Root == "" {
		return errors.New("local backend 需要 --backend，或在 storage.backend 中配置")
	}
	if o.Kind == "s3" {
		if err := o.S3.Validate(); err != nil {
			return err
		}
	}
	if o.Kind == "spdk" {
		o.SPDK.Socket = conf.ExpandUser(o.SPDK.Socket)
		if err := o.SPDK.Validate(); err != nil {
			return err
		}
	}
	if o.Kind == "array" {
		if o.arrayFlags != nil {
			if err := o.arrayFlags.GetConfig().UnmarshalKey(o.arrayGroup+".members", &o.Array.Members); err != nil {
				return fmt.Errorf("array members: %w", err)
			}
		}
		o.Array.TempDir = conf.ExpandUser(o.Array.TempDir)
		for i := range o.Array.Members {
			o.Array.Members[i].Path = conf.ExpandUser(o.Array.Members[i].Path)
			o.Array.Members[i].S3.TempDir = conf.ExpandUser(o.Array.Members[i].S3.TempDir)
			o.Array.Members[i].SPDK.Socket = conf.ExpandUser(o.Array.Members[i].SPDK.Socket)
		}
		if err := o.Array.Validate(); err != nil {
			return err
		}
	}
	o.Root = conf.ExpandUser(o.Root)
	o.S3.TempDir = conf.ExpandUser(o.S3.TempDir)
	return nil
}

// Open opens only the object backend. Use storage.Open for a complete core
// runtime with codec, metadata, cache and ownership locks. The caller owns any
// returned io.Closer and must close it after all backend users have stopped.
func (o *BackendConfig) Open(ctx context.Context) (backend.Backend, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if o.Kind == "s3" {
		return backend.NewS3(ctx, o.S3)
	}
	if o.Kind == "spdk" {
		return backend.NewSPDK(ctx, o.SPDK)
	}
	if o.Kind == "array" {
		return o.Array.Open(ctx)
	}
	if o.Kind == "memory" {
		return backend.NewMemory(), nil
	}
	return backend.NewLocal(o.Root)
}

func (o *BackendConfig) Description() string {
	if o.Kind == "spdk" {
		return "spdk:" + o.SPDK.Socket
	}
	if o.Kind == "array" {
		return o.Array.Level + ":" + o.Array.ID
	}
	if o.Kind == "memory" {
		return "memory (ephemeral)"
	}
	if o.Kind == "s3" {
		if o.S3.URL != "" {
			return o.S3.URL
		}
		return "s3://" + o.S3.Bucket + "/" + o.S3.Prefix
	}
	return o.Root
}

// Viper exposes nested settings maps. Redact both credential locations before
// config show prints either its text or JSON representation.
// RedactS3Credentials removes secrets recursively even from malformed or array configurations.
func RedactS3Credentials(settings map[string]any, prefix string) {
	for key, value := range settings {
		leaf := key
		if i := strings.LastIndex(leaf, "."); i >= 0 {
			leaf = leaf[i+1:]
		}
		switch leaf {
		case "access_key_id", "secret_access_key", "session_token":
			if scalar, ok := value.(string); !ok || scalar != "" {
				settings[key] = "[redacted]"
			}
			continue
		}
		switch nested := value.(type) {
		case map[string]any:
			RedactS3Credentials(nested, "")
		case []any:
			for _, item := range nested {
				if entry, ok := item.(map[string]any); ok {
					RedactS3Credentials(entry, "")
				}
			}
		case []map[string]any:
			for _, item := range nested {
				RedactS3Credentials(item, "")
			}
		}
	}
}
