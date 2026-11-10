package automount

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/utils"
)

// Entry is a prepared cron line and log destination; Update owns publication.
type Entry struct {
	line, log string
}

// AbsolutePath validates a boot-registration path and resolves it for stable identity.
func AbsolutePath(path string) (string, error) {
	if path == "" || strings.ContainsAny(path, "\x00\r\n") {
		return "", errors.New("开机挂载路径不能为空或包含换行/NUL")
	}
	return filepath.Abs(conf.ExpandUser(path))
}

func autoMountMarker(config string) string {
	return fmt.Sprintf("# compactfs-auto-mount:%x", sha256.Sum256([]byte(config)))
}

// shellQuote protects shell syntax. Cron additionally interprets percent signs
// before invoking the shell, even inside shell quotes.
func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func cronQuote(value string) string {
	parts := strings.Split(value, "%")
	for i := range parts {
		parts[i] = shellQuote(parts[i])
	}
	// Keep each escape outside quotes, separated from a preceding literal '\'.
	return strings.Join(parts, "\\%")
}

// Prepare validates prerequisites and preserves executable, cwd and explicit mount arguments.
func Prepare(config string, args []string) (*Entry, error) {
	config, err := AbsolutePath(config)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(config)
	if err != nil {
		return nil, fmt.Errorf("开机挂载需要已保存的配置文件 %s；先用 cpfs new 创建配置: %w", config, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("开机挂载配置不是普通文件：%s", config)
	}
	if _, err := exec.LookPath("crontab"); err != nil {
		return nil, fmt.Errorf("启用开机挂载需要安装 crontab 并启用 cron/crond: %w", err)
	}
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cwd, err := os.Getwd()
	if err != nil {
		return nil, err
	}
	defaultConfig, err := conf.DefaultPath()
	if err != nil {
		return nil, err
	}
	log := filepath.Join(filepath.Dir(defaultConfig), "run", fmt.Sprintf("service-%x.log", sha256.Sum256([]byte(config))))
	// Retain explicit mount overrides and cwd, but never recreate a volume or
	// modify crontab recursively when the saved command runs at boot.
	args = conf.OverrideArguments(args, "--config="+config, "--daemon=true", "--foreground=false", "--auto-mount=false", "--new-volume=false")
	command := []string{binary, "mount"}
	command = append(command, args...)
	for i, arg := range command {
		if strings.ContainsAny(arg, "\x00\r\n") {
			return nil, errors.New("开机挂载参数不能包含换行或 NUL")
		}
		command[i] = shellQuote(arg)
	}
	if strings.ContainsAny(cwd+log, "\x00\r\n") {
		return nil, errors.New("开机挂载工作目录或日志路径不能包含换行/NUL")
	}
	script := "cd " + shellQuote(cwd) + " && exec " + strings.Join(command, " ") + " >>" + shellQuote(log) + " 2>&1"
	return &Entry{line: "@reboot /bin/sh -c " + cronQuote(script) + " " + autoMountMarker(config) + "\n", log: log}, nil
}

func rewriteAutoMount(table []byte, config string, entry *Entry) []byte {
	var result bytes.Buffer
	marker := " " + autoMountMarker(config)
	for _, line := range strings.SplitAfter(string(table), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "@reboot ") && strings.HasSuffix(trimmed, marker) {
			continue
		}
		result.WriteString(line)
	}
	if entry != nil {
		if result.Len() > 0 && result.Bytes()[result.Len()-1] != '\n' {
			result.WriteByte('\n')
		}
		result.WriteString(entry.line)
	}
	return result.Bytes()
}

// Update publishes or removes only the selected volume entry under a cross-process lock.
func Update(config string, entry *Entry, output io.Writer) error {
	config, err := AbsolutePath(config)
	if err != nil {
		return err
	}
	defaultConfig, err := conf.DefaultPath()
	if err != nil {
		return err
	}
	// Serialize read/modify/write operations by this user across cpfs processes.
	unlock, err := utils.LockState(filepath.Join(filepath.Dir(defaultConfig), "run", "crontab"))
	if err != nil {
		return fmt.Errorf("锁定开机挂载任务: %w", err)
	}
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, "crontab", "-l")
	command.Env = append(os.Environ(), "LC_ALL=C")
	table, err := command.Output()
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.HasPrefix(strings.TrimSpace(string(exit.Stderr)), "no crontab for ") {
			return fmt.Errorf("读取当前用户 crontab 失败: %w", err)
		}
		table = nil
	}
	updated := rewriteAutoMount(table, config, entry)
	if entry != nil {
		if err := utils.MkdirAll(filepath.Dir(entry.log), 0o700); err != nil {
			return err
		}
	}
	if !bytes.Equal(table, updated) {
		command = exec.CommandContext(ctx, "crontab", "-")
		command.Stdin = bytes.NewReader(updated)
		if result, err := command.CombinedOutput(); err != nil {
			return fmt.Errorf("更新当前用户 crontab 失败: %w: %s", err, strings.TrimSpace(string(result)))
		}
	}
	if entry == nil {
		_, err = fmt.Fprintf(output, "已禁用开机挂载：%s（当前挂载不受影响）\n", config)
	} else {
		_, err = fmt.Fprintf(output, "已启用开机挂载：%s（当前用户 crontab @reboot）\n启动日志：%s\n", config, entry.log)
	}
	return err
}
