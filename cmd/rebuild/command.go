package rebuild

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the rebuild CLI configuration and execution lifecycle.
type Command struct {
	opts *storage.MaintenanceConfig
}

// New constructs an uninitialized offline command.
func New() *Command           { return &Command{} }
func (*Command) Name() string { return "rebuild" }
func (*Command) Help() string {
	return "校验并从 backend 备份恢复为 bbolt/Pebble（需停止挂载）"
}
func (c *Command) Init(args ...string) error {
	opts := &storage.MaintenanceConfig{}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.Block = true
		}
	}
	flags := lfhflag.NewFlagSet("compactfs rebuild", lfhflag.ContinueOnError)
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
	opts := c.opts
	selection, err := opts.MetadataSelection.Options(opts.Path)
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
	if len(backups) == 0 {
		return errors.New("backend 中没有匹配的元数据备份")
	}
	selected := backups[0]
	if opts.Snapshot != "latest" {
		found := false
		for _, item := range backups {
			if item.Key == opts.Snapshot {
				selected, found = item, true
				break
			}
		}
		if !found {
			return errors.New("指定 snapshot 不在可用备份列表中")
		}
	} else if opts.VolumeID == "" {
		for _, item := range backups {
			if item.VolumeID != selected.VolumeID {
				return errors.New("backend 有多个卷的备份；用 --volume-id 明确选择")
			}
		}
	}
	unlock, err := utils.LockState(opts.Path)
	if err != nil {
		return err
	}
	defer unlock()
	previous, err := meta.RestoreBackup(ctx, objects, selected, selection)
	if err != nil {
		return err
	}
	return storage.PrintMetadataResult(opts.JSON, map[string]any{"metadata": opts.Path, "snapshot": selected.Key, "volume_id": selected.VolumeID, "previous": previous})
}
