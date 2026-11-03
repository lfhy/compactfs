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
	flags.StringConfigVar(&o.backendRoot, "backend", storageGroup, "backend", defaultRoot, "local backend 根目录")
	group := storageGroup + ".s3"
	flags.StringConfigVar(&o.s3.Bucket, "s3-bucket", group, "bucket", "", "预先创建的 S3 bucket")
	flags.StringConfigVar(&o.s3.Region, "s3-region", group, "region", "", "S3 region；默认使用 AWS 配置，未配置则 us-east-1")
	flags.StringConfigVar(&o.s3.Endpoint, "s3-endpoint", group, "endpoint", "", "可选 S3 兼容服务的 http(s) endpoint")
	flags.StringConfigVar(&o.s3.Prefix, "s3-prefix", group, "prefix", "", "bucket 内的对象命名空间前缀")
	flags.BoolConfigVar(&o.s3.UsePathStyle, "s3-path-style", group, "path_style", false, "使用 path-style S3 寻址，适用于部分兼容服务")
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
	if o.backendType == "local" && o.backendRoot == "" {
		return errors.New("local backend 需要 --backend，或在 storage.backend 中配置")
	}
	if o.backendType == "s3" && strings.TrimSpace(o.s3.Bucket) == "" {
		return errors.New("s3 backend 需要 --s3-bucket，或配置对应 storage.s3.bucket")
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
		return "s3://" + o.s3.Bucket + "/" + o.s3.Prefix
	}
	return o.backendRoot
}
