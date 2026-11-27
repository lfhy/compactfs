package clusterruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// ParseProcessCommand validates executable argv for real fencing or provisioning.
func ParseProcessCommand(value string) ([]string, error) {
	var argv []string
	if err := json.Unmarshal([]byte(value), &argv); err != nil || len(argv) == 0 || argv[0] == "" {
		return nil, errors.New("fencing/provision命令必须是非空可执行文件JSON数组")
	}
	if err := validateProcessExecutable(argv[0]); err != nil {
		return nil, err
	}
	return argv, nil
}

func validateProcessExecutable(path string) error {
	if blockedProcessExecutable(path) {
		return errors.New("fencing/provision必须调用实际外部程序，不能使用shell或空操作")
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("cannot inspect fencing/provision executable %q: %w", path, err)
	}
	if blockedProcessExecutable(resolved) {
		return errors.New("fencing/provision必须调用实际外部程序，不能使用shell或空操作")
	}
	return nil
}

func blockedProcessExecutable(path string) bool {
	switch filepath.Base(path) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "false", "echo":
		return true
	default:
		return false
	}
}
