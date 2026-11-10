//go:build linux

package clustercli

import (
	"os/exec"
	"syscall"
)

// A crashed supervisor must release its child's ports and exclusive DBs before
// another supervisor resumes the same durable transition. Never adopt/kill a PID
// found through discovery; the kernel signal applies only to this owned child.
func configureSupervisedProcess(command *exec.Cmd) error {
	command.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return nil
}
