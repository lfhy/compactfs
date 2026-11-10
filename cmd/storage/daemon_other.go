//go:build !linux && !darwin && !freebsd && !openbsd && !netbsd && !dragonfly

package storage

import (
	"errors"
	"os/exec"
)

func detachMountProcess(*exec.Cmd) error {
	return errors.New("后台 FUSE 挂载需要 Unix 系统；请使用 --foreground")
}
