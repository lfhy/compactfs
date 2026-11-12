package compact

import (
	"context"
	"errors"
	"strings"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the compact CLI configuration and execution lifecycle.
type Command struct {
	opts *storage.MaintenanceConfig
}

// New constructs an uninitialized offline command.
func New() *Command           { return &Command{} }
func (*Command) Name() string { return "compact" }
func (*Command) Help() string {
	return "离线回收元数据空间：bbolt 重建并保留旧库，Pebble compact，native 检查点"
}
func (c *Command) Init(args ...string) error {
	opts := &storage.MaintenanceConfig{}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.Block = true
		}
	}
	flags := lfhflag.NewFlagSet("compactfs compact", lfhflag.ContinueOnError)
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
	c.opts = opts
	return nil
}
func (c *Command) Run(...string) error {
	if c.opts == nil {
		return errors.New("元数据命令尚未初始化")
	}
	opts := c.opts
	selection, err := opts.MetadataSelection.Options(opts.Path)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.Timeout)
	defer cancel()

	unlock, err := utils.LockState(opts.Path)
	if err != nil {
		return err
	}
	defer unlock()
	before, err := storage.MetadataDiskSize(opts.Path)
	if err != nil {
		return err
	}
	previous, err := meta.CompactMetadata(ctx, selection)
	if err != nil {
		return err
	}
	after, err := storage.MetadataDiskSize(opts.Path)
	if err != nil {
		return err
	}
	return storage.PrintMetadataResult(opts.JSON, map[string]any{"metadata": opts.Path, "before_bytes": before, "after_bytes": after, "previous": previous})
}
