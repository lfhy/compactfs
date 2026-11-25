//go:build !linux

package clusterruntime

import "os/exec"

// Non-Linux platforms retain os/exec's portable cancellation behavior. The
// rollout remains buildable there; process-group ownership is currently a
// Linux deployment guarantee and is documented as such.
func prepareMigrationRolloutCommand(_ *exec.Cmd) {}
