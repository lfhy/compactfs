//go:build !linux

package clustercli

import (
	"errors"
	"os/exec"
)

// Automatic supervision currently depends on Linux parent-death ownership.
func configureSupervisedProcess(command *exec.Cmd) error {
	return errors.New("automatic Meta supervision requires Linux parent-death process ownership")
}
