package clusterruntime

import (
	"encoding/json"
	"errors"
	"path/filepath"
)

// ParseProcessCommand validates executable argv for real fencing or provisioning.
func ParseProcessCommand(value string) ([]string, error) {
	var argv []string
	if err := json.Unmarshal([]byte(value), &argv); err != nil || len(argv) == 0 || argv[0] == "" {
		return nil, errors.New("fencing/provision命令必须是非空可执行文件JSON数组")
	}
	switch filepath.Base(argv[0]) {
	case "sh", "bash", "dash", "zsh", "fish", "cmd", "powershell", "true", "false", "echo":
		return nil, errors.New("fencing/provision必须调用实际外部程序，不能使用shell或空操作")
	}
	return argv, nil
}
