package synccli

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/lfhy/compactfs/cmd/control"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/core"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the sync CLI configuration and execution lifecycle.
type Command struct {
	mountpoint string
	timeout    time.Duration
	json       bool
}

func (c *Command) Name() string { return "sync" }
func (c *Command) Help() string {
	return "刷新原始缓存并等待所有压缩和后端写入完成"
}
func (c *Command) Init(args ...string) error {
	flags := lfhflag.NewFlagSet("compactfs sync", lfhflag.ContinueOnError)
	flags.DurationVar(&c.timeout, "timeout", 10*time.Minute, "等待后端排空的时间上限")
	flags.BoolVar(&c.json, "json", false, "以 JSON 输出同步后的统计")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if len(flags.Args()) != 1 || c.timeout <= 0 {
		return fmt.Errorf("sync 需要一个挂载点及正数 timeout")
	}
	c.mountpoint = flags.Args()[0]
	return nil
}
func (c *Command) Run(args ...string) error {
	var stats core.Stats
	if err := control.Request(c.mountpoint, "/sync", nil, &stats, http.MethodPost, c.timeout); err != nil {
		return err
	}
	if c.json {
		return json.NewEncoder(os.Stdout).Encode(stats)
	}
	fmt.Printf("后端同步完成：pending %d jobs/%s\n", stats.QueuePendingJobs, conf.FormatBytes(stats.QueuePendingBytes))
	return nil
}
