package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

type metadataCommand struct {
	name    string
	action  string
	opts    *metadataOptions
	storage *Profile
}
type metadataOptions struct {
	BackendConfig
	metadataSelection
	metadata string
	prefix   string
	volumeID string
	snapshot string
	block    bool
	json     bool
	timeout  time.Duration
}

func (c *metadataCommand) Name() string { return c.name }
func (c *metadataCommand) Help() string {
	switch c.name {
	case "backup":
		return "离线创建或列出 backend 元数据备份（create、list）"
	case "compact":
		return "离线回收元数据空间：bbolt 重建并保留旧库，Pebble 原生 compact"
	default:
		return "校验并从 backend 备份恢复为 bbolt/Pebble（需停止挂载）"
	}
}

func (c *metadataCommand) Init(args ...string) error {
	c.action = c.name
	if c.name == "backup" {
		c.action = "list"
		if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
			c.action, args = args[0], args[1:]
		}
		if c.action != "create" && c.action != "list" {
			return errors.New("backup 子命令为 create 或 list")
		}
	}
	opts := &metadataOptions{}
	// Select config namespace before parsing; this flag never changes defaults
	// after values have already been loaded by lfhy/flag.
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.block = true
		}
	}
	if c.action == "create" {
		storage, flags, err := Flags("compactfs backup create", opts.block)
		if err != nil {
			return err
		}
		flags.BoolVar(&opts.block, "block", opts.block, "使用 block.storage 配置")
		flags.BoolVar(&opts.json, "json", false, "输出 JSON")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if len(flags.Args()) != 0 {
			return errors.New("backup create 不接受位置参数")
		}
		if err := storage.Validate(); err != nil {
			return err
		}
		// Snapshot normalization can use CPU decoders and raw object writes;
		// it must not require a compression worker or start another scheduler.
		storage.metadataBackup, storage.codecName, storage.workerMode = false, "none", "local"
		c.storage, c.opts = storage, opts
		return nil
	}
	config, err := cmdconfig.DefaultPath()
	if err != nil {
		return err
	}
	root, metadata, _, err := defaultStoragePaths()
	if err != nil {
		return err
	}
	group := "storage"
	if opts.block {
		group = "block.storage"
		dir := filepath.Join(filepath.Dir(config), "blk")
		root, metadata = filepath.Join(dir, "backend"), filepath.Join(dir, "metadata.db")
	}
	flags := lfhflag.NewFlagSet("compactfs "+c.name, lfhflag.ContinueOnError)
	flags.ConfigFile(config).Name("config").Alias("c")
	opts.BackendConfig.Flags(flags, group, root)
	flags.StringConfigVar(&opts.metadata, "metadata", group, "metadata", metadata, "本地元数据文件或目录")
	opts.metadataSelection.flags(flags, group)
	flags.StringConfigVar(&opts.prefix, "metadata-backup-prefix", group+".backup", "prefix", meta.DefaultBackupPrefix, "backend 元数据备份前缀")
	flags.StringVar(&opts.volumeID, "volume-id", "", "指定备份所属卷；backend 有多个卷时必须指定")
	flags.StringVar(&opts.snapshot, "snapshot", "latest", "恢复的备份对象键，或 latest")
	flags.BoolVar(&opts.block, "block", opts.block, "使用 block.storage 配置")
	flags.BoolVar(&opts.json, "json", false, "输出 JSON")
	flags.DurationVar(&opts.timeout, "timeout", 10*time.Minute, "操作时间上限")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 || opts.timeout <= 0 {
		return errors.New("不接受位置参数；timeout 必须为正数")
	}
	opts.metadata = cmdconfig.ExpandUser(opts.metadata)
	if strings.TrimSpace(opts.metadata) == "" {
		return errors.New("metadata 路径不能为空")
	}
	if _, err := opts.metadataSelection.options(opts.metadata); err != nil {
		return err
	}
	if c.name != "compact" {
		if err := opts.BackendConfig.Validate(); err != nil {
			return err
		}
	}
	c.opts = opts
	return nil
}

func (c *metadataCommand) Run(...string) error {
	if c.opts == nil {
		return errors.New("元数据命令尚未初始化")
	}
	if c.action == "create" {
		return c.create()
	}
	opts := c.opts
	selection, err := opts.metadataSelection.options(opts.metadata)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()
	if c.name == "compact" {
		unlock, err := utils.LockState(opts.metadata)
		if err != nil {
			return err
		}
		defer unlock()
		before, err := metadataDiskSize(opts.metadata)
		if err != nil {
			return err
		}
		previous, err := meta.CompactMetadata(ctx, selection)
		if err != nil {
			return err
		}
		after, err := metadataDiskSize(opts.metadata)
		if err != nil {
			return err
		}
		return printMetadataResult(opts.json, map[string]any{"metadata": opts.metadata, "before_bytes": before, "after_bytes": after, "previous": previous})
	}
	objects, err := opts.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	backups, err := (meta.BackupStore{Backend: objects, Prefix: opts.prefix, VolumeID: opts.volumeID}).List(ctx)
	if err != nil {
		return err
	}
	if c.action == "list" {
		if opts.json {
			return json.NewEncoder(os.Stdout).Encode(backups)
		}
		for _, item := range backups {
			fmt.Printf("%s  %s  volume=%s\n", item.Key, formatBytes(item.Size), item.VolumeID)
		}
		return nil
	}
	if len(backups) == 0 {
		return errors.New("backend 中没有匹配的元数据备份")
	}
	selected := backups[0]
	if opts.snapshot != "latest" {
		found := false
		for _, item := range backups {
			if item.Key == opts.snapshot {
				selected, found = item, true
				break
			}
		}
		if !found {
			return errors.New("指定 snapshot 不在可用备份列表中")
		}
	} else if opts.volumeID == "" {
		for _, item := range backups {
			if item.VolumeID != selected.VolumeID {
				return errors.New("backend 有多个卷的备份；用 --volume-id 明确选择")
			}
		}
	}
	unlock, err := utils.LockState(opts.metadata)
	if err != nil {
		return err
	}
	defer unlock()
	previous, err := meta.RestoreBackup(ctx, objects, selected, selection)
	if err != nil {
		return err
	}
	return printMetadataResult(opts.json, map[string]any{"metadata": opts.metadata, "snapshot": selected.Key, "volume_id": selected.VolumeID, "previous": previous})
}

func metadataDiskSize(path string) (int64, error) {
	var size int64
	err := filepath.WalkDir(path, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size += info.Size()
		return nil
	})
	return size, err
}

func (c *metadataCommand) create() error {
	// Never initialize an empty namespace when the requested source was lost.
	if _, err := os.Stat(c.storage.metadataPath); err != nil {
		return err
	}
	runtime, err := Open(c.storage)
	if err != nil {
		return err
	}
	defer runtime.Close()
	ctx, cancel := context.WithTimeout(context.Background(), c.storage.backupTimeout)
	defer cancel()
	info, err := (meta.BackupStore{Backend: runtime.backend, VolumeID: runtime.FileSystem.Namespace().VolumeID(),
		Prefix: c.storage.backupPrefix, Retention: c.storage.backupRetention}).Create(ctx, runtime.FileSystem)
	if err != nil {
		return err
	}
	if err := runtime.Close(); err != nil {
		return err
	}
	if c.opts.json {
		return json.NewEncoder(os.Stdout).Encode(info)
	}
	fmt.Printf("已备份 %s (%s)\n", info.Key, formatBytes(info.Size))
	return nil
}

func printMetadataResult(asJSON bool, result map[string]any) error {
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	for _, key := range []string{"metadata", "metadata_engine", "volume_id", "snapshot", "before_bytes", "after_bytes", "previous"} {
		if value, ok := result[key]; ok {
			fmt.Printf("%s: %v\n", key, value)
		}
	}
	return nil
}
