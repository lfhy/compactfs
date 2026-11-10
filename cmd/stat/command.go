package stat

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/lfhy/compactfs/cmd/control"
	"github.com/lfhy/compactfs/fs/core"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the stat CLI configuration and execution lifecycle.
type Command struct {
	opts *statOptions
}

type statOptions struct {
	mountpoint string
	json       bool
	detail     bool
	watch      bool
	interval   time.Duration
}

func (c *Command) Name() string { return "stat" }

func (c *Command) Help() string {
	return "查看挂载的元数据请求、实时队列、压缩、缓存和 backend 统计"
}

func (c *Command) Init(args ...string) error {
	opts := &statOptions{detail: true, interval: time.Second}
	flags := lfhflag.NewFlagSet("compactfs stat", lfhflag.ContinueOnError)
	flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
	flags.BoolVar(&opts.detail, "detail", true, "输出完整统计（默认开启）")
	flags.BoolVar(&opts.watch, "watch", false, "持续刷新统计")
	flags.DurationVar(&opts.interval, "interval", time.Second, "刷新间隔，例如 1s")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 {
		return fmt.Errorf("stat 需要 FUSE 挂载点或 blk 元数据目录，例如 compactfs stat /mnt/compactfs")
	}
	if opts.interval <= 0 {
		return fmt.Errorf("stat interval 必须大于 0")
	}
	opts.mountpoint = flags.Args()[0]
	c.opts = opts
	return nil
}

func (c *Command) Run(args ...string) error {
	if c.opts == nil {
		return fmt.Errorf("stat 参数未初始化")
	}
	for {
		var stats core.Stats
		if err := control.JSON(c.opts.mountpoint, "/stats", nil, &stats); err != nil {
			return err
		}
		if c.opts.json {
			if err := json.NewEncoder(os.Stdout).Encode(stats); err != nil {
				return err
			}
		} else if c.opts.detail {
			control.PrintStats(stats)
		} else {
			control.PrintStatsBrief(stats)
		}
		if !c.opts.watch {
			return nil
		}
		time.Sleep(c.opts.interval)
	}
}
