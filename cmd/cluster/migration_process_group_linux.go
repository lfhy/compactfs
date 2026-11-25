//go:build linux

package clusterruntime

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// prepareMigrationRolloutCommand gives each operator command its own process
// group. A lifecycle command may launch a helper before its context expires;
// cancelling only the group leader would leave that helper holding output
// descriptors or continuing a stop/fence/start action. The group is owned by
// this command and is never shared with the rollout coordinator.
func prepareMigrationRolloutCommand(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.WaitDelay = 2 * time.Second
	command.Cancel = func() error {
		if command.Process == nil {
			return os.ErrProcessDone
		}
		if err := syscall.Kill(-command.Process.Pid, syscall.SIGKILL); err != nil {
			if errors.Is(err, syscall.ESRCH) {
				return os.ErrProcessDone
			}
			return err
		}
		return nil
	}
}
