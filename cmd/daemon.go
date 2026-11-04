package cmd

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const mountReadyEnv = "COMPACTFS_MOUNT_READY_FD"

func (c *mountCommand) startDaemon() error {
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	args := append([]string(nil), c.args...)
	// The final foreground override must be before a literal "--".
	end := len(args)
	for i, arg := range args {
		if arg == "--" {
			end = i
			break
		}
	}
	args = append(args[:end], append([]string{"--foreground=true"}, args[end:]...)...)
	command := exec.Command(binary, append([]string{"mount"}, args...)...)
	logPath := expandUser(c.opts.daemonLog)
	if logPath == "" {
		config, err := DefaultConfigPath()
		if err != nil {
			return err
		}
		hash := sha256.Sum256([]byte(c.opts.mountpoint))
		logPath = filepath.Join(filepath.Dir(config), "run", fmt.Sprintf("mount-%x.log", hash[:8]))
	}
	logPath, err = filepath.Abs(logPath)
	if err != nil {
		return err
	}
	pid, err := launchMountDaemon(command, logPath, c.opts.startupTimeout)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "compactfs mounted %s (daemon pid=%d, log=%s)\n", c.opts.mountpoint, pid, logPath)
	return nil
}

// launchMountDaemon keeps the original cwd, environment and full argument list.
// It acknowledges only after the child's FUSE mount and diagnostics are ready.
func launchMountDaemon(command *exec.Cmd, logPath string, timeout time.Duration) (int, error) {
	if timeout <= 0 {
		return 0, errors.New("daemon startup timeout must be positive")
	}
	if err := detachMountProcess(command); err != nil {
		return 0, err
	}
	if err := utils.MkdirAll(filepath.Dir(logPath), 0700); err != nil {
		return 0, err
	}
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return 0, err
	}
	defer log.Close()
	null, err := os.Open(os.DevNull)
	if err != nil {
		return 0, err
	}
	defer null.Close()
	reader, writer, err := os.Pipe()
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	defer writer.Close()
	command.Stdin = null
	command.Stdout, command.Stderr = log, log
	fd := 3 + len(command.ExtraFiles)
	command.ExtraFiles = append(command.ExtraFiles, writer)
	if command.Env == nil {
		command.Env = os.Environ()
	}
	// Replace a stale readiness variable rather than duplicating it.
	env := make([]string, 0, len(command.Env)+1)
	for _, value := range command.Env {
		if !strings.HasPrefix(value, mountReadyEnv+"=") {
			env = append(env, value)
		}
	}
	command.Env = append(env, mountReadyEnv+"="+strconv.Itoa(fd))
	if err := command.Start(); err != nil {
		return 0, err
	}
	_ = writer.Close()
	pid := command.Process.Pid
	waited := make(chan error, 1)
	go func() { waited <- command.Wait() }()
	ready := make(chan error, 1)
	go func() {
		data := make([]byte, len("READY\n"))
		_, err := io.ReadFull(reader, data)
		if err == nil && string(data) != "READY\n" {
			err = errors.New("invalid mount readiness response")
		}
		ready <- err
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var startupErr error
	select {
	case err := <-ready:
		if err == nil {
			return pid, nil
		}
		startupErr = fmt.Errorf("daemon 未确认挂载成功: %w", err)
	case err := <-waited:
		return 0, fmt.Errorf("daemon 启动失败: %v；日志：%s", err, logPath)
	case <-timer.C:
		startupErr = fmt.Errorf("daemon 挂载启动超时（%s）", timeout)
	}
	// Own only this child. SIGTERM allows its storage close path to finish.
	_ = command.Process.Signal(os.Interrupt)
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		_ = command.Process.Kill()
		<-waited
	}
	return 0, fmt.Errorf("%w；日志：%s", startupErr, logPath)
}

func takeMountReadyFile() (*os.File, error) {
	value := os.Getenv(mountReadyEnv)
	if value == "" {
		return nil, nil
	}
	_ = os.Unsetenv(mountReadyEnv)
	fd, err := strconv.Atoi(value)
	if err != nil || fd < 3 {
		return nil, errors.New("invalid daemon readiness descriptor")
	}
	file := os.NewFile(uintptr(fd), "mount-readiness")
	if file == nil {
		return nil, errors.New("invalid daemon readiness descriptor")
	}
	return file, nil
}
func signalMountReady(file *os.File) error {
	if file == nil {
		return nil
	}
	_, err := io.WriteString(file, "READY\n")
	return errors.Join(err, file.Close())
}
