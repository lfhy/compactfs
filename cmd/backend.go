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
}

func (o *backendOptions) flags(flags *lfhflag.FlagSet, storageGroup, defaultRoot string) {
	flags.StringConfigVar(&o.backendType, "backend-type", storageGroup, "backend_type", "local", "对象后端：local（别名 disk）或 s3")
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
}

func (o *backendOptions) validate() error {
	o.backendType = strings.ToLower(strings.TrimSpace(o.backendType))
	switch o.backendType {
	case "", "disk":
		o.backendType = "local"
	case "local", "s3":
	default:
		return fmt.Errorf("未知 backend-type %q，可用 local（disk）或 s3", o.backendType)
	}
	if strings.HasPrefix(o.backendRoot, "s3://") {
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
	return backend.NewLocal(o.backendRoot)
}

func (o *backendOptions) description() string {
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
		name := strings.TrimPrefix(prefix+"."+key, ".")
		if nested, ok := value.(map[string]any); ok {
			redactS3Credentials(nested, name)
			continue
		}
		for _, group := range []string{"storage.s3.", "block.storage.s3."} {
			if name == group+"access_key_id" || name == group+"secret_access_key" || name == group+"session_token" {
				if value != "" {
					settings[key] = "[redacted]"
				}
			}
		}
	}
}
