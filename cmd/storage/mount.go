package storage

import (
	"errors"
	"path/filepath"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/utils/pprofserver"
	lfhflag "github.com/lfhy/flag"
)

// MountConfig binds the shared export configuration used by mount, setup and boot registration.
type MountConfig struct {
	Profile                       *Profile
	Mountpoint                    string
	Daemon, Foreground, AutoMount bool
	DaemonLog                     string
	StartupTimeout                time.Duration
	PprofListen                   string
	PprofBlock, PprofMutex        bool
}

// MountFlags binds the complete export schema without reading files or opening storage.
func MountFlags(name string, args []string) (*MountConfig, *lfhflag.FlagSet, error) {
	c := &MountConfig{}
	opts, flags, err := Flags(name, false)
	if err != nil {
		return nil, nil, err
	}
	flags.StringConfigVar(&c.Mountpoint, "mountpoint", "fuse", "mountpoint", "", "挂载点；也可使用位置参数覆盖")
	flags.BoolConfigVar(&c.Daemon, "daemon", "daemon", "enabled", conf.ConfigArgument(args) != "", "后台挂载；显式 -c 时默认开启")
	flags.BoolVar(&c.Foreground, "foreground", false, "保持前台，供调试或 systemd 使用")
	flags.BoolVar(&c.AutoMount, "auto-mount", false, "挂载成功后向当前用户 crontab 添加 @reboot；需已保存配置")
	flags.StringConfigVar(&c.DaemonLog, "daemon-log", "daemon", "log_file", "", "后台进程日志路径")
	flags.DurationConfigVar(&c.StartupTimeout, "startup-timeout", "daemon", "startup_timeout", 60*time.Second, "等待后台实际挂载成功的时间上限")
	flags.StringConfigVar(&c.PprofListen, "pprof-listen", "mount", "pprof_listen", "", "仅回环IP的FUSE进程诊断监听；默认关闭，不并入业务端口")
	flags.BoolConfigVar(&c.PprofBlock, "pprof-block", "mount", "pprof_block", false, "诊断监听期间采样全部Go block事件；默认关闭")
	flags.BoolConfigVar(&c.PprofMutex, "pprof-mutex", "mount", "pprof_mutex", false, "诊断监听期间采样全部Go mutex竞争；默认关闭")
	c.Profile = opts
	return c, flags, nil
}

// ParseMount parses and validates configuration without opening storage or starting a process.
func ParseMount(name string, args []string, gateway conf.GatewayOptions) (*MountConfig, *lfhflag.FlagSet, error) {
	c, flags, err := MountFlags(name, args)
	if err != nil {
		return nil, nil, err
	}
	opts := c.Profile
	if err := flags.Parse(args); err != nil {
		return nil, nil, err
	}
	if len(flags.Args()) > 1 {
		return nil, nil, errors.New("mount 只接受一个挂载点")
	}
	if len(flags.Args()) == 1 {
		c.Mountpoint = flags.Args()[0]
	}
	if c.Mountpoint == "" {
		return nil, nil, errors.New("mount 需要挂载点：位置参数、--mountpoint 或 fuse.mountpoint")
	}
	c.Mountpoint, err = filepath.Abs(conf.ExpandUser(c.Mountpoint))
	if err != nil {
		return nil, nil, err
	}
	if c.StartupTimeout <= 0 {
		return nil, nil, errors.New("startup-timeout 必须大于 0")
	}
	if (c.PprofBlock || c.PprofMutex) && c.PprofListen == "" {
		return nil, nil, errors.New("--pprof-block and --pprof-mutex require --pprof-listen")
	}
	if c.PprofListen != "" {
		c.PprofListen, err = pprofserver.NormalizeListen(c.PprofListen)
		if err != nil {
			return nil, nil, err
		}
	}
	if _, err := opts.FUSEConfig.Options(); err != nil {
		return nil, nil, err
	}
	opts.ApplyGateway(gateway, conf.OptionPresent(flags, args, "server"))
	if err := opts.Validate(); err != nil {
		return nil, nil, err
	}
	c.Profile = opts

	return c, flags, nil
}
