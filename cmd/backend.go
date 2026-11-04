package cmd

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/lfhy/compactfs/fs/backend"
	lfhflag "github.com/lfhy/flag"
)

// backendOptions is shared by mount, block storage and usage inspection so an
// S3 configuration cannot silently fall back to an unrelated local directory.
type backendOptions struct {
	backendType string
	backendRoot string
	s3          backend.S3Config
	array       backend.ArrayConfig
	arrayFlags  *lfhflag.FlagSet
	arrayGroup  string
}

func (o *backendOptions) flags(flags *lfhflag.FlagSet, storageGroup, defaultRoot string) {
	flags.StringConfigVar(&o.backendType, "backend-type", storageGroup, "backend_type", "local", "对象后端：local（disk）、s3、array 或 memory（测试）")
	flags.StringConfigVar(&o.backendRoot, "backend", storageGroup, "backend", defaultRoot, "local backend 根目录，或 s3://bucket/prefix")
	group := storageGroup + ".s3"
	flags.StringConfigVar(&o.s3.URL, "s3-url", group, "url", "", "S3 位置：s3://bucket/prefix，可代替 bucket/prefix")
	flags.StringConfigVar(&o.s3.Bucket, "s3-bucket", group, "bucket", "", "预先创建的 S3 bucket")
	flags.StringConfigVar(&o.s3.Region, "s3-region", group, "region", "", "S3 region；默认使用 AWS 配置，未配置则 us-east-1")
	flags.StringConfigVar(&o.s3.Endpoint, "s3-endpoint", group, "endpoint", "", "可选 S3 兼容服务的 http(s) endpoint")
	flags.StringConfigVar(&o.s3.Prefix, "s3-prefix", group, "prefix", "", "bucket 内的对象命名空间前缀")
	flags.BoolConfigVar(&o.s3.UsePathStyle, "s3-path-style", group, "path_style", false, "使用 path-style S3 寻址，适用于部分兼容服务")
	flags.StringConfigVar(&o.s3.AddressingStyle, "s3-addressing-style", group, "addressing_style", "auto", "S3 寻址格式：auto、path 或 virtual")
	flags.StringConfigVar(&o.s3.AccessKeyID, "s3-access-key-id", group, "access_key_id", "", "可选 S3 AK；需与 secret-access-key 配对")
	flags.StringConfigVar(&o.s3.SecretAccessKey, "s3-secret-access-key", group, "secret_access_key", "", "可选 S3 SK；未配置时使用 AWS 凭据链")
	flags.StringConfigVar(&o.s3.SessionToken, "s3-session-token", group, "session_token", "", "可选临时凭据 session token")
	flags.StringConfigVar(&o.s3.TempDir, "s3-temp-dir", group, "temp_dir", "", "非 seek 上传流的临时目录；默认系统临时目录")
	o.arrayFlags, o.arrayGroup = flags, storageGroup+".array"
	group = o.arrayGroup
	flags.StringConfigVar(&o.array.ID, "array-id", group, "id", "", "固定阵列 ID，setup 自动生成")
	flags.StringConfigVar(&o.array.Level, "raid-level", group, "level", "raid1", "raid0/1/5/6/10/50/60 或 ec")
	flags.IntConfigVar(&o.array.DataShards, "data-shards", group, "data_shards", 0, "EC 数据片数")
	flags.IntConfigVar(&o.array.ParityShards, "parity-shards", group, "parity_shards", 0, "EC 校验片数")
	flags.IntConfigVar(&o.array.GroupSize, "raid-group-size", group, "group_size", 0, "RAID50/60 每组成员数")
	flags.IntConfigVar(&o.array.Parallel, "array-parallel", group, "parallel", 8, "阵列成员 I/O 并发上限")
	flags.StringConfigVar(&o.array.TempDir, "array-temp-dir", group, "temp_dir", "", "阵列流式编码临时目录")
}

func (o *backendOptions) validate() error {
	o.backendType = strings.ToLower(strings.TrimSpace(o.backendType))
	switch o.backendType {
	case "", "disk":
		o.backendType = "local"
	case "local", "s3", "array", "memory":
	default:
		return fmt.Errorf("未知 backend-type %q，可用 local、s3、array、memory", o.backendType)
	}
	if strings.HasPrefix(o.backendRoot, "s3://") && o.backendType != "array" && o.backendType != "memory" {
		if o.s3.URL != "" && o.s3.URL != o.backendRoot {
			return errors.New("backend S3 URI 与 s3-url 配置冲突")
		}
		o.backendType, o.s3.URL = "s3", o.backendRoot
	}
	if o.backendType == "local" && o.backendRoot == "" {
		return errors.New("local backend 需要 --backend，或在 storage.backend 中配置")
	}
	if o.backendType == "s3" {
		if err := o.s3.Validate(); err != nil {
			return err
		}
	}
	if o.backendType == "array" {
		if o.arrayFlags != nil {
			if err := o.arrayFlags.GetConfig().UnmarshalKey(o.arrayGroup+".members", &o.array.Members); err != nil {
				return fmt.Errorf("array members: %w", err)
			}
		}
		o.array.TempDir = expandUser(o.array.TempDir)
		for i := range o.array.Members {
			o.array.Members[i].Path = expandUser(o.array.Members[i].Path)
			o.array.Members[i].S3.TempDir = expandUser(o.array.Members[i].S3.TempDir)
		}
		if err := o.array.Validate(); err != nil {
			return err
		}
	}
	o.backendRoot = expandUser(o.backendRoot)
	o.s3.TempDir = expandUser(o.s3.TempDir)
	return nil
}

func (o *backendOptions) open(ctx context.Context) (backend.Backend, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	if o.backendType == "s3" {
		return backend.NewS3(ctx, o.s3)
	}
	if o.backendType == "array" {
		return o.array.Open(ctx)
	}
	if o.backendType == "memory" {
		return backend.NewMemory(), nil
	}
	return backend.NewLocal(o.backendRoot)
}

func (o *backendOptions) description() string {
	if o.backendType == "array" {
		return o.array.Level + ":" + o.array.ID
	}
	if o.backendType == "memory" {
		return "memory (ephemeral)"
	}
	if o.backendType == "s3" {
		if o.s3.URL != "" {
			return o.s3.URL
		}
		return "s3://" + o.s3.Bucket + "/" + o.s3.Prefix
	}
	return o.backendRoot
}

// Viper exposes nested settings maps. Redact both credential locations before
// config show prints either its text or JSON representation.
func redactS3Credentials(settings map[string]any, prefix string) {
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
			redactS3Credentials(nested, "")
		case []any:
			for _, item := range nested {
				if entry, ok := item.(map[string]any); ok {
					redactS3Credentials(entry, "")
				}
			}
		case []map[string]any:
			for _, item := range nested {
				redactS3Credentials(item, "")
			}
		}
	}
}
