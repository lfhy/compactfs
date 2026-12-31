//go:build linux

package backend

import (
	"errors"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// Linux 将未完成写入留在无目录项的 inode 上。进程在发布前退出时由内核回收。
// 另开独立的只读句柄，既能在发布前检查写句柄 Close，又能在链接受限时从头读回。
func openUnnamedStage(directory string) (*os.File, *os.File, error) {
	fd, err := unix.Open(directory, unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0600)
	if err != nil {
		if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EISDIR) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	writer := os.NewFile(uintptr(fd), directory)
	pin, err := os.Open("/proc/self/fd/" + strconv.Itoa(fd))
	if err != nil {
		if e := writer.Close(); e != nil {
			return nil, nil, errors.Join(err, e)
		}
		// 没有可用的 procfs 时，输入还未被消费。资源耗尽和 I/O 错误必须向上传递。
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, unix.ENOTDIR) {
			return nil, nil, nil
		}
		return nil, nil, err
	}
	return writer, pin, nil
}
