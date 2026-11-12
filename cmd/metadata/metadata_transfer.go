package metadata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the metadata CLI configuration and execution lifecycle.
type Command struct {
	action  string
	opts    *metadataTransferOptions
	storage *storage.Profile // export needs backend/raw-cache normalization
}

type metadataTransferOptions struct {
	storage.MetadataSelection
	metadata string
	input    string
	output   string
	to       string
	toEngine string
	block    bool
	json     bool
	timeout  time.Duration
}

func (*Command) Name() string { return "metadata" }
func (*Command) Help() string {
	return "离线导出、导入或迁移 bbolt/Pebble（export、import、migrate）"
}

func (c *Command) Init(args ...string) error {
	if len(args) > 0 && (args[0] == "--help" || args[0] == "-h") {
		fmt.Println("compactfs metadata export --config volume.toml --output image.db\ncompactfs metadata import --input image.db --metadata path --metadata-engine pebble\ncompactfs metadata migrate --metadata source --to target --to-engine pebble")
		return lfhflag.ErrHelp
	}
	if len(args) == 0 {
		return fmt.Errorf("metadata 需要 export、import 或 migrate 子命令：export --output image.db；import --input image.db --metadata path --metadata-engine pebble；migrate --metadata source --to target --to-engine pebble")
	}
	c.action, args = args[0], args[1:]
	if c.action != "export" && c.action != "import" && c.action != "migrate" {
		return errors.New("metadata 子命令为 export、import、migrate")
	}
	opts := &metadataTransferOptions{}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			opts.block = true
		}
	}
	var flags *lfhflag.FlagSet
	if c.action == "export" {
		profile, set, err := storage.Flags("compactfs metadata export", opts.block)
		if err != nil {
			return err
		}
		c.storage, flags = profile, set
		flags.StringVar(&opts.output, "output", "", "独立二进制快照路径；不覆盖已有文件")
	} else {
		config, err := conf.DefaultPath()
		if err != nil {
			return err
		}
		_, metadata, _, err := storage.DefaultPaths()
		if err != nil {
			return err
		}
		group := "storage"
		if opts.block {
			group = "block.storage"
			metadata = filepath.Join(filepath.Dir(config), "blk", "metadata.db")
		}
		flags = lfhflag.NewFlagSet("compactfs metadata "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(config).Name("config").Alias("c")
		flags.StringConfigVar(&opts.metadata, "metadata", group, "metadata", metadata, "import 目标或 migrate 源元数据路径")
		opts.MetadataSelection.Flags(flags, group)
		if c.action == "import" {
			flags.StringVar(&opts.input, "input", "", "由 metadata export 生成的二进制快照")
		} else {
			flags.StringVar(&opts.to, "to", "", "新数据库路径；不覆盖现有文件或目录")
			flags.StringVar(&opts.toEngine, "to-engine", "", "目标引擎：bbolt、pebble 或 native（必须明确指定）")
		}
	}
	flags.BoolVar(&opts.block, "block", opts.block, "使用 block.storage 配置")
	flags.BoolVar(&opts.json, "json", false, "输出 JSON")
	flags.DurationVar(&opts.timeout, "timeout", 10*time.Minute, "操作时间上限")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 || opts.timeout <= 0 {
		return errors.New("不接受位置参数；timeout 必须为正数")
	}
	if c.action == "export" {
		if err := c.storage.Validate(); err != nil {
			return err
		}
		c.storage = c.storage.ForMaintenance(storage.MaintenancePolicy{})
		opts.metadata, opts.output = c.storage.MetadataPath(), conf.ExpandUser(opts.output)
		if err := meta.ValidateTransferPaths(opts.metadata, opts.output); err != nil {
			return err
		}
	} else {
		opts.metadata = conf.ExpandUser(opts.metadata)
		if strings.TrimSpace(opts.metadata) == "" {
			return errors.New("metadata 路径不能为空")
		}
		if _, err := opts.MetadataSelection.Options(opts.metadata); err != nil {
			return err
		}
		if c.action == "import" {
			opts.input = conf.ExpandUser(opts.input)
			if err := meta.ValidateTransferPaths(opts.input, opts.metadata); err != nil {
				return err
			}
		} else {
			opts.to = conf.ExpandUser(opts.to)
			kind, err := meta.NormalizeEngine(opts.toEngine)
			if err != nil {
				return err
			}
			if kind == meta.EngineAuto {
				return errors.New("migrate 必须指定 --to-engine bbolt、pebble 或 native")
			}
			opts.toEngine = kind
			if err := meta.ValidateTransferPaths(opts.metadata, opts.to); err != nil {
				return err
			}
		}
	}
	c.opts = opts
	return nil
}

func (c *Command) Run(...string) error {
	if c.opts == nil {
		return errors.New("metadata 参数未初始化")
	}
	opts := c.opts
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()
	if c.action == "export" {
		if _, err := os.Stat(opts.metadata); err != nil {
			return err
		}
		runtime, err := storage.Open(c.storage)
		if err != nil {
			return err
		}
		defer runtime.Close()
		info, err := meta.Export(ctx, runtime.FileSystem, opts.output)
		if err != nil {
			return err
		}
		if err := runtime.Close(); err != nil {
			return err
		}
		return printImageInfo(opts.json, info)
	}
	selection, err := opts.MetadataSelection.Options(opts.metadata)
	if err != nil {
		return err
	}
	paths := []string{opts.metadata}
	if c.action == "migrate" {
		paths = append(paths, opts.to)
	}
	unlock, err := lockMetadataPaths(paths)
	if err != nil {
		return err
	}
	defer unlock()
	if c.action == "import" {
		if err := meta.Import(ctx, opts.input, selection); err != nil {
			return err
		}
		kind, err := selection.Kind()
		if err != nil {
			return err
		}
		return storage.PrintMetadataResult(opts.json, map[string]any{"metadata": opts.metadata, "metadata_engine": kind, "snapshot": opts.input})
	}
	target := selection
	target.Path, target.Engine = opts.to, opts.toEngine
	info, err := meta.Migrate(ctx, selection, target)
	if err != nil {
		return err
	}
	return printImageInfo(opts.json, info)
}

func lockMetadataPaths(paths []string) (func(), error) {
	paths = append([]string(nil), paths...)
	for i := range paths {
		absolute, err := filepath.Abs(paths[i])
		if err != nil {
			return nil, err
		}
		paths[i] = absolute
	}
	sort.Strings(paths)
	var unlocks []func()
	release := func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}
	for _, path := range paths {
		unlock, err := utils.LockState(path)
		if err != nil {
			release()
			return nil, err
		}
		unlocks = append(unlocks, unlock)
	}
	return release, nil
}

func printImageInfo(asJSON bool, info meta.ImageInfo) error {
	if asJSON {
		return json.NewEncoder(os.Stdout).Encode(info)
	}
	fmt.Printf("path: %s\nvolume_id: %s\nimage_bytes: %d\nimage_sha256: %s\n", info.Path, info.VolumeID, info.Size, info.SHA256)
	return nil
}
