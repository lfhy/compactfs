package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	lfhflag "github.com/lfhy/flag"
)

type unmountCommand struct {
	mountpoint  string
	socketPoint string
	timeout     time.Duration
}

func (*unmountCommand) Name() string { return "umount" }
func (*unmountCommand) Help() string {
	return "同步 backend 后卸载 FUSE：umount [-c volume.toml] 或 umount 挂载点"
}
func (c *unmountCommand) Init(args ...string) error {
	config, err := cmdconfig.DefaultPath()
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
	c.mountpoint, err = filepath.Abs(cmdconfig.ExpandUser(c.mountpoint))
	if err != nil {
		return err
	}
	// Resolve aliases before consulting mountinfo and the per-mount socket.
	c.socketPoint = c.mountpoint
	c.mountpoint, err = filepath.EvalSymlinks(c.mountpoint)
	return err
}
func (c *unmountCommand) Run(...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	if err := unmountCompactFS(ctx, c.mountpoint, c.socketPoint); err != nil {
		return err
	}
	_, err := fmt.Fprintf(os.Stdout, "已卸载：%s\n", c.mountpoint)
	return err
}
