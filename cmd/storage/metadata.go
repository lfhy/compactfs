package storage

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	lfhflag "github.com/lfhy/flag"
)

// MaintenanceConfig binds the common offline metadata and backend input schema.
// Each maintenance command owns its own operation and lifecycle.
type MaintenanceConfig struct {
	BackendConfig
	MetadataSelection
	Path     string
	Prefix   string
	VolumeID string
	Snapshot string
	Block    bool
	JSON     bool
	Timeout  time.Duration
}

// Flags binds the shared offline metadata input without selecting or executing a command.
func (opts *MaintenanceConfig) Flags(flags *lfhflag.FlagSet) error {
	config, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	root, metadata, _, err := DefaultPaths()
	if err != nil {
		return err
	}
	group := "storage"
	if opts.Block {
		group = "block.storage"
		dir := filepath.Join(filepath.Dir(config), "blk")
		root, metadata = filepath.Join(dir, "backend"), filepath.Join(dir, "metadata.db")
	}
	flags.ConfigFile(config).Name("config").Alias("c")
	opts.BackendConfig.Flags(flags, group, root)
	flags.StringConfigVar(&opts.Path, "metadata", group, "metadata", metadata, "本地元数据文件或目录")
	opts.MetadataSelection.Flags(flags, group)
	flags.StringConfigVar(&opts.Prefix, "metadata-backup-prefix", group+".backup", "prefix", meta.DefaultBackupPrefix, "backend 元数据备份前缀")
	flags.StringVar(&opts.VolumeID, "volume-id", "", "指定备份所属卷；backend 有多个卷时必须指定")
	flags.StringVar(&opts.Snapshot, "snapshot", "latest", "恢复的备份对象键，或 latest")
	flags.BoolVar(&opts.Block, "block", opts.Block, "使用 block.storage 配置")
	flags.BoolVar(&opts.JSON, "json", false, "输出 JSON")
	flags.DurationVar(&opts.Timeout, "timeout", 10*time.Minute, "操作时间上限")

	return nil
}

// MetadataDiskSize counts native database files before and after offline compaction.
func MetadataDiskSize(path string) (int64, error) {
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

// PrintMetadataResult renders the common offline metadata result fields.
func PrintMetadataResult(asJSON bool, result map[string]any) error {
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
