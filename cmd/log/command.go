package log

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/lfhy/compactfs/cmd/control"
	"github.com/lfhy/compactfs/fs/core"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the log CLI configuration and execution lifecycle.
type Command struct {
	opts *logOptions
}

type logOptions struct {
	mountpoint string
	tail       int
	follow     bool
	interval   time.Duration
	errorsOnly bool
	path       string
	json       bool
}

func (c *Command) Name() string { return "log" }

func (c *Command) Help() string {
	return "查看挂载的写回、压缩、缓存和错误事件"
}

func (c *Command) Init(args ...string) error {
	opts := &logOptions{tail: 200, interval: time.Second}
	flags := lfhflag.NewFlagSet("compactfs log", lfhflag.ContinueOnError)
	flags.IntVar(&opts.tail, "tail", 200, "显示最近事件数量")
	flags.BoolVar(&opts.follow, "follow", false, "持续跟踪新事件")
	flags.DurationVar(&opts.interval, "interval", time.Second, "跟踪间隔，例如 1s")
	flags.BoolVar(&opts.errorsOnly, "errors", false, "只显示错误事件")
	flags.StringVar(&opts.path, "path", "", "按文件名或路径过滤")
	flags.BoolVar(&opts.json, "json", false, "以 JSON 输出")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 {
		return fmt.Errorf("log 需要一个挂载点，例如 compactfs log /mnt/compactfs")
	}
	if opts.tail <= 0 {
		return fmt.Errorf("log tail 必须大于 0")
	}
	if opts.interval <= 0 {
		return fmt.Errorf("log interval 必须大于 0")
	}
	opts.mountpoint = flags.Args()[0]
	c.opts = opts
	return nil
}

func (c *Command) Run(args ...string) error {
	if c.opts == nil {
		return fmt.Errorf("log 参数未初始化")
	}
	var after uint64
	for {
		query := url.Values{}
		query.Set("after", fmt.Sprintf("%d", after))
		query.Set("limit", fmt.Sprintf("%d", c.opts.tail))
		if c.opts.errorsOnly {
			query.Set("errors", "1")
		}
		if c.opts.path != "" {
			query.Set("path", c.opts.path)
		}
		var snapshot core.LogSnapshot
		if err := control.JSON(c.opts.mountpoint, "/logs", query, &snapshot); err != nil {
			return err
		}
		if c.opts.json {
			for _, entry := range snapshot.Entries {
				if err := json.NewEncoder(os.Stdout).Encode(entry); err != nil {
					return err
				}
			}
		} else {
			for _, entry := range snapshot.Entries {
				control.PrintLogEntry(entry)
			}
		}
		after = snapshot.NextSeq
		if !c.opts.follow {
			return nil
		}
		time.Sleep(c.opts.interval)
	}
}
