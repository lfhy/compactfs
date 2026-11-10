// Package quota implements the quota CLI command.
package quota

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
	"github.com/lfhy/compactfs/fs/quota"
	"github.com/lfhy/compactfs/utils"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the quota CLI configuration and execution lifecycle.
type Command struct {
	action string
	args   []string
	show   *showOptions
	set    *setOptions
}

func (c *Command) Name() string { return "quota" }

func (c *Command) Help() string {
	return "查看压缩比和用量，或设置 FUSE 的逻辑容量上限（show、ratio、set）"
}

func (c *Command) Init(args ...string) error {
	c.action = "show"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action = strings.ToLower(args[0])
		args = args[1:]
	}
	switch c.action {
	case "show", "ratio":
		opts := &showOptions{}
		defaultConfig, err := conf.DefaultPath()
		if err != nil {
			return err
		}
		defaultBackend, defaultMetadata, defaultCache, err := storage.DefaultPaths()
		if err != nil {
			return err
		}
		flags := lfhflag.NewFlagSet("compactfs quota "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(defaultConfig).Name("config").Alias("c")
		opts.BackendConfig.Flags(flags, "storage", defaultBackend)
		flags.StringConfigVar(&opts.metadataPath, "metadata", "storage", "metadata", defaultMetadata, "元数据路径：bbolt 文件或 Pebble 目录")
		opts.MetadataSelection.Flags(flags, "storage")
		flags.StringConfigVar(&opts.cacheRoot, "cache", "storage", "cache", defaultCache, "可选 SSD cache 目录")
		flags.StringConfigVar(&opts.limitText, "limit", "fuse", "quota_bytes", "0", "quota 上限，支持 KiB/MiB/GiB；0 表示不限")
		flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if err := opts.BackendConfig.Validate(); err != nil {
			return err
		}
		opts.metadataPath = conf.ExpandUser(opts.metadataPath)
		if _, err := opts.MetadataSelection.Options(opts.metadataPath); err != nil {
			return err
		}
		opts.cacheRoot = conf.ExpandUser(opts.cacheRoot)
		c.show = opts
	case "set":
		opts := &setOptions{}
		configPath := conf.ConfigArgument(args)
		if configPath == "" {
			var err error
			configPath, err = conf.DefaultPath()
			if err != nil {
				return err
			}
		} else {
			configPath = conf.ExpandUser(configPath)
		}
		if err := conf.EnsureFile(configPath); err != nil {
			return err
		}
		flags := lfhflag.NewFlagSet("compactfs quota set", lfhflag.ContinueOnError)
		flags.ConfigFile(configPath).Name("config").Alias("c")
		flags.StringConfigVar(&opts.limitText, "limit", "fuse", "quota_bytes", "", "quota 上限，支持 KiB/MiB/GiB；0 表示不限")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if strings.TrimSpace(opts.limitText) == "" {
			return errors.New("quota set 需要 --limit，例如 --limit 100GiB；清除上限请使用 --limit 0")
		}
		opts.configPath = flags.GetConfig().GetConfigPath()
		if opts.configPath == "" {
			opts.configPath = configPath
		}
		c.set = opts
	default:
		return fmt.Errorf("未知 quota 子命令 %q，可用 show、ratio、set", c.action)
	}
	c.args = args
	return nil
}

func (c *Command) Run(args ...string) error {
	switch c.action {
	case "show":
		return c.runShow(false)
	case "ratio":
		return c.runShow(true)
	case "set":
		return c.runSet()
	default:
		return fmt.Errorf("未知 quota 子命令 %q", c.action)
	}
}

type showOptions struct {
	storage.BackendConfig
	storage.MetadataSelection
	metadataPath string
	cacheRoot    string
	limitText    string
	json         bool
}

type setOptions struct {
	configPath string
	limitText  string
}

func (c *Command) runShow(ratioOnly bool) (err error) {
	opts := c.show
	if opts == nil {
		return errors.New("quota show 参数未初始化")
	}
	limit, err := conf.ParseBytes(opts.limitText)
	if err != nil {
		return fmt.Errorf("解析 quota 上限: %w", err)
	}
	ctx := context.Background()
	objects, err := opts.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	if closer, ok := objects.(io.Closer); ok {
		defer func() { err = errors.Join(err, closer.Close()) }()
	}
	var namespace *meta.Namespace
	var engine meta.Engine
	if opts.metadataPath != "" {
		unlock, err := utils.LockState(opts.metadataPath)
		if err != nil {
			return err
		}
		defer unlock()
		selection, err := opts.MetadataSelection.Options(opts.metadataPath)
		if err != nil {
			return err
		}
		engine, err = meta.Open(selection)
		if err != nil {
			return err
		}
		defer engine.Close()
		namespace, err = meta.OpenNamespace(ctx, engine)
		if err != nil {
			return err
		}
	}
	report, err := quota.Analyze(ctx, namespace, objects, opts.cacheRoot, limit)
	if err != nil {
		return err
	}
	if opts.json {
		if ratioOnly {
			return json.NewEncoder(os.Stdout).Encode(struct {
				CompressionRatio   float64 `json:"compression_ratio"`
				PhysicalSavingsPct float64 `json:"physical_savings_percent"`
			}{report.CompressionRatio, report.PhysicalSavingsPct})
		}
		return json.NewEncoder(os.Stdout).Encode(report)
	}
	if ratioOnly {
		if report.UniqueStoredBytes == 0 {
			fmt.Println("压缩比: N/A（没有已引用 chunk）")
			return nil
		}
		fmt.Printf("压缩比: %.2fx\n节省: %.2f%%\n", report.CompressionRatio, report.PhysicalSavingsPct)
		return nil
	}
	printReport(report)
	return nil
}

func (c *Command) runSet() error {
	limit, err := conf.ParseBytes(c.set.limitText)
	if err != nil {
		return fmt.Errorf("解析 quota 上限: %w", err)
	}
	if err := conf.EnsureFile(c.set.configPath); err != nil {
		return err
	}
	flags := lfhflag.NewFlagSet("compactfs quota set", lfhflag.ContinueOnError)
	flags.ConfigFile(c.set.configPath).Name("config").Alias("c")
	config := flags.GetConfig()
	config.WriteToConfig("fuse", "quota_bytes", limit)
	if limit == 0 {
		fmt.Printf("已清除 FUSE quota 上限: %s\n", c.set.configPath)
	} else {
		fmt.Printf("已设置 FUSE quota 上限: %s (%s)\n", conf.FormatBytes(limit), c.set.configPath)
	}
	return nil
}

func printReport(report quota.Report) {
	fmt.Printf("逻辑用量: %s\n", conf.FormatBytes(report.LogicalBytes))
	fmt.Printf("唯一原始数据: %s\n", conf.FormatBytes(report.UniqueRawBytes))
	fmt.Printf("唯一存储数据: %s\n", conf.FormatBytes(report.UniqueStoredBytes))
	fmt.Printf("backend chunk 用量: %s (%d objects)\n", conf.FormatBytes(report.BackendBytes), report.BackendObjects)
	fmt.Printf("cache 用量: %s (%d files)\n", conf.FormatBytes(report.CacheBytes), report.CacheFiles)
	fmt.Printf("文件: %d，目录: %d，引用 chunk: %d，去重 chunk: %d\n", report.Files, report.Directories, report.ReferencedChunks, report.UniqueChunks)
	if report.UniqueStoredBytes == 0 {
		fmt.Println("压缩比: N/A")
	} else {
		fmt.Printf("压缩比: %.2fx，节省: %.2f%%\n", report.CompressionRatio, report.PhysicalSavingsPct)
	}
	if report.QuotaLimitBytes <= 0 {
		fmt.Println("FUSE quota: unlimited")
	} else {
		remaining := report.QuotaLimitBytes - report.LogicalBytes
		if remaining < 0 {
			remaining = 0
		}
		fmt.Printf("FUSE quota: %s / %s，剩余 %s\n", conf.FormatBytes(report.LogicalBytes), conf.FormatBytes(report.QuotaLimitBytes), conf.FormatBytes(remaining))
	}
}

// conf.ParseBytes accepts plain bytes and binary units such as MiB/GiB. Decimal
// units are accepted too, which keeps shell scripts compatible with common
// quota conventions.
