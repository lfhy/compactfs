//go:build linux || darwin || freebsd || openbsd || netbsd || dragonfly

package mount

import (
	"os/exec"
	"syscall"
)

func detachMountProcess(command *exec.Cmd) error {
	command.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	return nil
}
