//go:build linux

package umount

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/lfhy/compactfs/cmd/control"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/stat"
)

type fuseMountInfo struct {
	id, kind, source string
}

func findFuseMount(table, target string) (fuseMountInfo, bool) {
	var found fuseMountInfo
	var ok bool
	unescape := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	for _, line := range strings.Split(table, "\n") {
		left, right, valid := strings.Cut(line, " - ")
		if !valid {
			continue
		}
		fields, details := strings.Fields(left), strings.Fields(right)
		if len(fields) < 6 || len(details) < 2 || unescape.Replace(fields[4]) != target {
			continue
		}
		found, ok = fuseMountInfo{id: fields[0], kind: details[0], source: unescape.Replace(details[1])}, true
	}
	return found, ok
}

func compactFSMount(target string) (fuseMountInfo, error) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return fuseMountInfo{}, err
	}
	info, ok := findFuseMount(string(data), target)
	if !ok || info.source != "compactfs" || (info.kind != "fuse.compactfs" && info.kind != "cpfs") {
		return fuseMountInfo{}, fmt.Errorf("%s 不是 compactfs FUSE 挂载点", target)
	}
	return info, nil
}

func unmountCompactFS(ctx context.Context, target, requested string) error {
	before, err := compactFSMount(target)
	if err != nil {
		return err
	}
	var stats core.Stats
	// The CLI records diagnostics using the supplied mount path. It may have
	// been mounted through a symlink; otherwise an alias uses the real path.
	socketPoint := target
	if socket, err := stat.SocketPath(requested); err == nil {
		if _, err := os.Lstat(socket); err == nil {
			socketPoint = requested
		}
	}
	deadline, _ := ctx.Deadline()
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return context.DeadlineExceeded
	}
	if err := control.Request(socketPoint, "/sync", nil, &stats, http.MethodPost, remaining); err != nil {
		return fmt.Errorf("同步失败，保留当前挂载: %w", err)
	}
	actual, err := filepath.EvalSymlinks(stats.MountPoint)
	if err != nil || actual != target {
		return errors.New("挂载诊断返回的路径不匹配，拒绝卸载")
	}
	after, err := compactFSMount(target)
	if err != nil || after.id != before.id {
		return errors.New("同步期间挂载发生变化，拒绝卸载")
	}
	command := exec.CommandContext(ctx, "fusermount3", "-u", "--", target)
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("卸载 %s 失败: %w: %s", target, err, strings.TrimSpace(string(output)))
	}
	return waitMountExit(ctx, stats.PID)
}

// A CLI mount exits after releasing storage. An SDK may export FUSE in a
// longer-lived application, so only wait for our own executable, never kill it.
func waitMountExit(ctx context.Context, pid int) error {
	if pid <= 0 || pid == os.Getpid() {
		return nil
	}
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	self, err := os.Stat(binary)
	if err != nil {
		return err
	}
	process := "/proc/" + strconv.Itoa(pid)
	other, err := os.Stat(process + "/exe")
	if os.IsNotExist(err) || (err == nil && !os.SameFile(self, other)) {
		return nil
	}
	if err != nil {
		return err
	}
	readState := func() (string, string, error) {
		data, err := os.ReadFile(process + "/stat")
		if err != nil {
			return "", "", err
		}
		end := strings.LastIndexByte(string(data), ')')
		fields := strings.Fields(string(data)[end+1:])
		if end < 0 || len(fields) < 20 {
			return "", "", errors.New("invalid /proc process stat")
		}
		return fields[0], fields[19], nil // process state and starttime
	}
	_, start, err := readState()
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		state, current, err := readState()
		if os.IsNotExist(err) || (err == nil && (state == "Z" || state == "X" || current != start)) {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("已卸载，但等待挂载进程释放存储超时: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}
