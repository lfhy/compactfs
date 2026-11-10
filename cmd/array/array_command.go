package array

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils"
)

// Command owns the array CLI configuration and execution lifecycle.
type Command struct {
	storage          *storage.Profile
	key, prefix      string
	all, block, json bool
	timeout          time.Duration
}

func (*Command) Name() string { return "array" }
func (*Command) Help() string {
	return "离线修复 RAID/EC 对象：array repair -c 配置 --all"
}
func (c *Command) Init(args ...string) error {
	if len(args) > 0 && args[0] == "repair" {
		args = args[1:]
	} else if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		return errors.New("array 子命令为 repair")
	}
	for _, arg := range args {
		if arg == "--block" || arg == "--block=true" {
			c.block = true
		}
	}
	profile, flags, err := storage.Flags("compactfs array repair", c.block)
	if err != nil {
		return err
	}
	flags.StringVar(&c.key, "key", "", "修复一个逻辑对象键（chunks/... 或元数据备份）")
	flags.StringVar(&c.prefix, "prefix", "", "--all 时限制逻辑对象前缀")
	flags.BoolVar(&c.all, "all", false, "枚举并重建全部逻辑对象")
	flags.BoolVar(&c.block, "block", c.block, "使用 block.storage 配置")
	flags.BoolVar(&c.json, "json", false, "输出 JSON")
	flags.DurationVar(&c.timeout, "timeout", time.Hour, "整次离线修复超时")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 0 || c.all == (c.key != "") {
		return errors.New("array repair 需要 --all 或 --key，不能同时使用")
	}
	if c.timeout <= 0 {
		return errors.New("timeout 必须大于 0")
	}
	if c.prefix != "" && !c.all {
		return errors.New("prefix 仅供 --all 使用")
	}
	if err := profile.Validate(); err != nil {
		return err
	}
	if profile.Kind != "array" {
		return errors.New("array repair 需要 backend_type=array")
	}
	c.storage = profile
	return nil
}
func (c *Command) Run(...string) error {
	if c.storage == nil {
		return errors.New("array 参数未初始化")
	}
	unlock, err := utils.LockState(c.storage.MetadataPath())
	if err != nil {
		return err
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	objects, err := c.storage.BackendConfig.Open(ctx)
	if err != nil {
		return err
	}
	array := objects.(*backend.Array)
	// The database may itself be lost. Repair objects first, then rebuild metadata.
	// If it exists, reject an accidental configuration change before rewriting.
	if _, err := os.Stat(c.storage.MetadataPath()); err == nil {
		options, err := c.storage.MetadataOptions()
		if err != nil {
			return err
		}
		engine, err := meta.Open(options)
		if err != nil {
			return err
		}
		bindErr := meta.EnsureBackendIdentity(ctx, engine, array.StorageIdentity())
		if err := errors.Join(bindErr, engine.Close()); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	keys := []string{c.key}
	if c.all {
		inventory, err := array.List(ctx, c.prefix)
		if err != nil {
			return err
		}
		keys = make([]string, len(inventory))
		for i, object := range inventory {
			keys[i] = object.Key
		}
	}
	start := time.Now()
	for i, key := range keys {
		if err := array.Repair(ctx, key); err != nil {
			return fmt.Errorf("修复 %q 失败（已完成 %d/%d）: %w", key, i, len(keys), err)
		}
	}
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(struct {
			Array          string  `json:"array"`
			Repaired       int     `json:"repaired"`
			ElapsedSeconds float64 `json:"elapsed_seconds"`
		}{c.storage.Description(), len(keys), time.Since(start).Seconds()})
	}
	fmt.Printf("阵列 %s 已修复 %d 个对象（%s）\n", c.storage.Description(), len(keys), time.Since(start).Round(time.Millisecond))
	return nil
}
