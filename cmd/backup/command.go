package backup

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the backup CLI configuration and execution lifecycle.
type Command struct {
	action  string
	opts    *storage.MaintenanceConfig
	storage *storage.Profile
}

// New constructs an uninitialized offline command.
func New() *Command           { return &Command{} }
func (*Command) Name() string { return "backup" }
func (*Command) Help() string {
	return "离线创建或列出 backend 元数据备份（create、list）"
}
func (c *Command) Init(args ...string) error {
	c.action = "list"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action, args = args[0], args[1:]
	}
	if c.action != "create" && c.action != "list" {
		return errors.New("backup 子命令为 create 或 list")
	}
	opts := &storage.MaintenanceConfig{}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.Block = true
		}
	}
	if c.action == "create" {
		profile, flags, err := storage.Flags("compactfs backup create", opts.Block)
		if err != nil {
			return err
		}
		flags.BoolVar(&opts.Block, "block", opts.Block, "使用 block.storage 配置")
		flags.BoolVar(&opts.JSON, "json", false, "输出 JSON")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if len(flags.Args()) != 0 {
			return errors.New("backup create 不接受位置参数")
		}
		if err := profile.Validate(); err != nil {
			return err
		}
		// Snapshot normalization can use CPU decoders and raw object writes;
		// it must not require a compression worker or start another scheduler.
		profile = profile.ForMaintenance(storage.MaintenancePolicy{})
		c.storage, c.opts = profile, opts
		return nil
	}
	flags := lfhflag.NewFlagSet("compactfs backup", lfhflag.ContinueOnError)
	if err := opts.Flags(flags); err != nil {
		return err
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 || opts.Timeout <= 0 {
		return errors.New("不接受位置参数；timeout 必须为正数")
	}
	opts.Path = conf.ExpandUser(opts.Path)
	if strings.TrimSpace(opts.Path) == "" {
		return errors.New("metadata 路径不能为空")
	}
	if _, err := opts.MetadataSelection.Options(opts.Path); err != nil {
		return err
	}
	if err := opts.BackendConfig.Validate(); err != nil {
		return err
	}
	c.opts = opts
	return nil
}
func (c *Command) Run(...string) (err error) {
	if c.opts == nil {
		return errors.New("元数据命令尚未初始化")
	}
	if c.action == "create" {
		return c.create()
	}
	opts := c.opts
	_, err = opts.MetadataSelection.Options(opts.Path)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.Timeout)
	defer cancel()
	objects, err := opts.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	if closer, ok := objects.(io.Closer); ok {
		defer func() { err = errors.Join(err, closer.Close()) }()
	}
	backups, err := (meta.BackupStore{Backend: objects, Prefix: opts.Prefix, VolumeID: opts.VolumeID}).List(ctx)
	if err != nil {
		return err
	}
	if c.action == "list" {
		if opts.JSON {
			return json.NewEncoder(os.Stdout).Encode(backups)
		}
		for _, item := range backups {
			fmt.Printf("%s  %s  volume=%s\n", item.Key, conf.FormatBytes(item.Size), item.VolumeID)
		}
		return nil
	}

	return nil

}
func (c *Command) create() error {
	// Never initialize an empty namespace when the requested source was lost.
	if _, err := os.Stat(c.storage.MetadataPath()); err != nil {
		return err
	}
	runtime, err := storage.Open(c.storage)
	if err != nil {
		return err
	}
	defer runtime.Close()
	ctx, cancel := context.WithTimeout(context.Background(), c.storage.BackupOptions().Timeout)
	defer cancel()
	info, err := (meta.BackupStore{Backend: runtime.Backend, VolumeID: runtime.FileSystem.Namespace().VolumeID(),
		Prefix: c.storage.BackupOptions().Prefix, Retention: c.storage.BackupOptions().Retention}).Create(ctx, runtime.FileSystem)
	if err != nil {
		return err
	}
	if err := runtime.Close(); err != nil {
		return err
	}
	if c.opts.JSON {
		return json.NewEncoder(os.Stdout).Encode(info)
	}
	fmt.Printf("已备份 %s (%s)\n", info.Key, conf.FormatBytes(info.Size))
	return nil
}
