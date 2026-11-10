package service

import (
	"errors"
	"io"
	"os"

	"github.com/lfhy/compactfs/cmd/automount"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	lfhflag "github.com/lfhy/flag"
)

// Command owns the service CLI configuration and execution lifecycle.
type Command struct {
	action, config string
}

func (*Command) Name() string { return "service" }
func (*Command) Help() string {
	return "enable/disable：用当前用户 crontab @reboot 启用或禁用开机挂载"
}
func (c *Command) Init(args ...string) error {
	if len(args) == 0 {
		return errors.New("用法：cpfs service enable|disable [-c volume.toml]")
	}
	c.action = args[0]
	name := "cpfs service " + c.action
	if c.action == "--help" || c.action == "-h" {
		name = "cpfs service enable|disable"
	} else if c.action != "enable" && c.action != "disable" {
		return errors.New("用法：cpfs service enable|disable [-c volume.toml]")
	} else {
		args = args[1:]
	}
	path, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	f := lfhflag.NewFlagSet(name, lfhflag.ContinueOnError)
	// Disable must also work after a config has been removed or damaged.
	f.StringVar(&c.config, "config", path, "卷配置路径；默认 ~/.compactfs/config.toml")
	f.Alias("config", "c")
	f.SetConfigFlagName("service-input")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) != 0 {
		return errors.New("service 不接受位置参数；请用 -c 指定配置")
	}
	c.config, err = automount.AbsolutePath(c.config)
	return err
}
func (c *Command) Run(...string) error {
	return c.run(os.Stdout)
}
func (c *Command) run(output io.Writer) error {
	var entry *automount.Entry
	if c.action == "enable" {
		// Only parse/validate configuration. Never open a second metadata writer.
		if _, _, err := storage.ParseMount("compactfs mount", []string{"-c", c.config}, conf.GatewayOptions{}); err != nil {
			return err
		}
		var err error
		entry, err = automount.Prepare(c.config, nil)
		if err != nil {
			return err
		}
	}
	return automount.Update(c.config, entry, output)
}
