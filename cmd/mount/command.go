// Package mount implements the mount CLI command.
package mount

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/cmd/automount"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/export/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/utils/pprofserver"
)

// Command starts the public FUSE daemon. Keeping construction here makes
// the command useful for benchmarks and small deployments while the fs package
// remains the reusable library API.
type Command struct {
	gatewayOptions conf.GatewayOptions
	*storage.MountConfig
	args       []string
	bootEntry  *automount.Entry
	configPath string
}

func (c *Command) Name() string { return "mount" }

func (c *Command) Help() string {
	return "启动 compactfs FUSE 挂载（默认读取 ~/.compactfs/config.toml）"
}

func (c *Command) Init(args ...string) error {
	config, flags, err := storage.ParseMount("compactfs mount", args, c.gatewayOptions)
	if err != nil {
		return err
	}
	c.MountConfig = config
	opts := config.Profile
	c.args = append([]string(nil), args...)
	if c.gatewayOptions.Gateway != "" && opts.Remote().Server == c.gatewayOptions.Gateway {
		c.args = conf.OverrideArguments(c.args, "--gw="+c.gatewayOptions.Gateway)
	}
	c.bootEntry = nil
	if c.AutoMount {
		c.configPath = flags.GetConfig().GetConfigPath()
		if c.configPath == "" {
			c.configPath, err = conf.DefaultPath()
			if err != nil {
				return err
			}
		}
		c.bootEntry, err = automount.Prepare(c.configPath, c.args)
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Command) Run(args ...string) (result error) {
	if c.MountConfig == nil || c.Profile == nil {
		return errors.New("mount 参数未初始化")
	}
	opts := c.Profile
	if c.Daemon && !c.Foreground {
		if err := c.startDaemon(); err != nil {
			return err
		}
		if c.bootEntry != nil {
			if err := automount.Update(c.configPath, c.bootEntry, os.Stdout); err != nil {
				return fmt.Errorf("当前挂载已启动，但注册开机挂载失败: %w", err)
			}
		}
		return nil
	}
	ready, err := takeMountReadyFile()
	if err != nil {
		return err
	}
	if ready != nil {
		defer ready.Close()
	}
	if err := os.MkdirAll(c.Mountpoint, 0o755); err != nil {
		return fmt.Errorf("create mountpoint: %w", err)
	}
	storage, err := storage.OpenExport(opts)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.Close()) }()
	var profileServer *pprofserver.Server
	if c.PprofListen != "" {
		profileServer, err = pprofserver.Listen(c.PprofListen, pprofserver.Options{Block: c.PprofBlock, Mutex: c.PprofMutex})
		if err != nil {
			return fmt.Errorf("start mount pprof diagnostics: %w", err)
		}
		defer func() { result = errors.Join(result, profileServer.Close()) }()
	}
	filesystem := storage.FileSystem
	fuseOptions, err := opts.FUSEConfig.Options()
	if err != nil {
		return err
	}
	// OpenExport owns the local writer lock, and this command exposes mutations
	// only through this mount. History and raw writeback can report a topology
	// error after committing it, which still requires the short TTL policy.
	if local, ok := filesystem.(*core.FileSystem); ok && runtime.GOOS == "linux" {
		fuseOptions.ExclusiveMetadataCache = opts.KernelMetadataCache && !local.HasWriteback() && !local.HistoryEnabled() && !fuseOptions.DirectIO
	}
	if err := storage.StartDiagnostics(c.Mountpoint); err != nil {
		return err
	}
	server, err := fuse.Mount(filesystem, c.Mountpoint, fuseOptions)
	if err != nil {
		return fmt.Errorf("mount %s: %w", c.Mountpoint, err)
	}
	backendDescription := opts.BackendConfig.Description()
	if filesystem.IsRemote() {
		backendDescription = opts.Remote().Server
	}
	fmt.Fprintf(os.Stderr, "compactfs mounted %s (codec=%s, backend=%s)\n", c.Mountpoint, storage.Description, backendDescription)
	if c.bootEntry != nil {
		if err := automount.Update(c.configPath, c.bootEntry, os.Stdout); err != nil {
			_ = server.Unmount()
			server.Wait()
			return err
		}
	}
	waitDone := make(chan struct{})
	go func() {
		server.Wait()
		close(waitDone)
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)
	if err := signalMountReady(ready); err != nil {
		_ = server.Unmount()
		server.Wait()
		return err
	}
	select {
	case <-signals:
		_ = server.Unmount()
	case <-waitDone:
	}
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		return errors.New("等待 FUSE 卸载超时")
	}
	return nil
}
