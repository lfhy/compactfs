// Package config implements the config CLI command.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the config CLI configuration and execution lifecycle.
type Command struct {
	action string
	show   *configShowOptions
	set    *configSetOptions
}

func (c *Command) Name() string { return "config" }

func (c *Command) Help() string {
	return "查看或修改 ~/.compactfs/config.toml（show、path、set）"
}

func (c *Command) Init(args ...string) error {
	c.action = "show"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		c.action = strings.ToLower(args[0])
		args = args[1:]
	}
	switch c.action {
	case "show", "path":
		defaultConfig, err := conf.DefaultPath()
		if err != nil {
			return err
		}
		opts := &configShowOptions{}
		flags := lfhflag.NewFlagSet("compactfs config "+c.action, lfhflag.ContinueOnError)
		flags.ConfigFile(defaultConfig).Name("config").Alias("c")
		flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
		if err := flags.Parse(args); err != nil {
			return err
		}
		opts.path = flags.GetConfig().GetConfigPath()
		if opts.path == "" {
			opts.path = defaultConfig
		}
		c.show = opts
	case "set":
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
		opts := &configSetOptions{}
		flags := lfhflag.NewFlagSet("compactfs config set", lfhflag.ContinueOnError)
		flags.ConfigFile(configPath).Name("config").Alias("c")
		flags.StringVar(&opts.key, "key", "", "任意配置键，例如 storage.backend")
		flags.StringVar(&opts.value, "value", "", "任意配置值")
		flags.StringVar(&opts.backend, "backend", "", "设置 storage.backend")
		flags.StringVar(&opts.metadata, "metadata", "", "设置 storage.metadata")
		flags.StringVar(&opts.cache, "cache", "", "设置 storage.cache")
		flags.StringVar(&opts.quota, "quota", "", "设置 fuse.quota_bytes，支持 KiB/MiB/GiB")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if opts.key == "" && opts.backend == "" && opts.metadata == "" && opts.cache == "" && opts.quota == "" {
			return errors.New("config set 需要 --key/--value，或 --backend、--metadata、--cache、--quota")
		}
		opts.path = flags.GetConfig().GetConfigPath()
		if opts.path == "" {
			opts.path = configPath
		}
		c.set = opts
	default:
		return fmt.Errorf("未知 config 子命令 %q，可用 show、path、set", c.action)
	}
	return nil
}

func (c *Command) Run(args ...string) error {
	switch c.action {
	case "show":
		return c.runShow()
	case "path":
		fmt.Println(c.show.path)
		return nil
	case "set":
		return c.runSet()
	default:
		return fmt.Errorf("未知 config 子命令 %q", c.action)
	}
}

type configShowOptions struct {
	path string
	json bool
}

type configSetOptions struct {
	path     string
	key      string
	value    string
	backend  string
	metadata string
	cache    string
	quota    string
}

func (c *Command) runShow() error {
	config := lfhflag.NewFlagSet("compactfs config show", lfhflag.ContinueOnError)
	config.ConfigFile(c.show.path).Name("config").Alias("c")
	if err := config.Parse(nil); err != nil {
		return err
	}
	settings := config.GetConfig().GetAllConfigValues()
	storage.RedactS3Credentials(settings, "")
	if c.show.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Path     string         `json:"path"`
			Settings map[string]any `json:"settings"`
		}{c.show.path, settings})
	}
	fmt.Printf("配置文件: %s\n", c.show.path)
	if len(settings) == 0 {
		fmt.Println("（文件不存在或尚未配置）")
		return nil
	}
	for key, value := range settings {
		fmt.Printf("%s = %v\n", key, value)
	}
	return nil
}

func (c *Command) runSet() error {
	if c.set.key != "" && c.set.value == "" {
		return errors.New("使用 --key 时必须同时提供 --value")
	}
	if err := conf.EnsureFile(c.set.path); err != nil {
		return err
	}
	config := lfhflag.NewFlagSet("compactfs config set", lfhflag.ContinueOnError)
	config.ConfigFile(c.set.path).Name("config").Alias("c")
	file := config.GetConfig()
	if c.set.key != "" {
		file.WriteToConfig("", c.set.key, c.set.value)
	}
	if c.set.backend != "" {
		file.WriteToConfig("storage", "backend", c.set.backend)
	}
	if c.set.metadata != "" {
		file.WriteToConfig("storage", "metadata", c.set.metadata)
	}
	if c.set.cache != "" {
		file.WriteToConfig("storage", "cache", c.set.cache)
	}
	if c.set.quota != "" {
		limit, err := conf.ParseBytes(c.set.quota)
		if err != nil {
			return fmt.Errorf("解析 quota: %w", err)
		}
		file.WriteToConfig("fuse", "quota_bytes", limit)
	}
	fmt.Printf("已更新配置: %s\n", c.set.path)
	return nil
}
