package umount

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the umount CLI configuration and execution lifecycle.
type Command struct {
	mountpoint  string
	socketPoint string
	timeout     time.Duration
}

func (*Command) Name() string { return "umount" }
func (*Command) Help() string {
	return "同步 backend 后卸载 FUSE：umount [-c volume.toml] 或 umount 挂载点"
}
func (c *Command) Init(args ...string) error {
	config, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet("cpfs umount", lfhflag.ContinueOnError)
	f.ConfigFile(config).Name("config").Alias("c")
	f.StringConfigVar(&c.mountpoint, "mountpoint", "fuse", "mountpoint", "", "待卸载的 FUSE 挂载点")
	f.DurationVar(&c.timeout, "timeout", 10*time.Minute, "同步、卸载及等待挂载进程退出的总时间上限")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) > 1 {
		return errors.New("umount 最多接受一个挂载点")
	}
	if len(f.Args()) == 1 {
		c.mountpoint = f.Args()[0]
	}
	if c.mountpoint == "" || c.timeout <= 0 {
		return errors.New("umount 需要挂载点或含 fuse.mountpoint 的配置，timeout 必须为正数")
	}
	c.mountpoint, err = filepath.Abs(conf.ExpandUser(c.mountpoint))
	if err != nil {
		return err
	}
	// Resolve aliases before consulting mountinfo and the per-mount socket.
	c.socketPoint = c.mountpoint
	c.mountpoint, err = filepath.EvalSymlinks(c.mountpoint)
	return err
}
func (c *Command) Run(...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	if err := unmountCompactFS(ctx, c.mountpoint, c.socketPoint); err != nil {
		return err
	}
	_, err := fmt.Fprintf(os.Stdout, "已卸载：%s\n", c.mountpoint)
	return err
}
