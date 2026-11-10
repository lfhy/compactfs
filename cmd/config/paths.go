// Package config provides shared CLI configuration paths, parsing and durable
// publication. It does not import command implementations or open storage.
package config

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/lfhy/compactfs/utils"
)

const DefaultGatewayURL = "http://127.0.0.1:7420"

// GatewayOptions belongs to one CLI invocation. Explicit distinguishes an
// explicit/configured gateway from the local default, keeping local volumes local.
type GatewayOptions struct {
	Gateway    string
	Explicit   bool
	FromCLI    bool
	ConfigPath string
}

// DefaultPath resolves the current user's ~/.compactfs/config.toml on each call.
func DefaultPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("find user home: %w", err)
	}
	return filepath.Join(home, ".compactfs", "config.toml"), nil
}

// ExpandUser expands only ~ and ~/ relative to the current user home.
func ExpandUser(path string) string {
	if path == "~" || strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err == nil {
			if path == "~" {
				return home
			}
			return filepath.Join(home, strings.TrimPrefix(path, "~/"))
		}
	}
	return path
}

// ParseBytes parses nonnegative binary or decimal capacities, with zero for
// empty, none or unlimited. It does not apply a storage-specific default.
func ParseBytes(value string) (int64, error) {
	text := strings.TrimSpace(strings.ToLower(value))
	if text == "" || text == "unlimited" || text == "none" {
		return 0, nil
	}
	units := []struct {
		suffix string
		factor uint64
	}{
		{"kib", 1 << 10}, {"mib", 1 << 20}, {"gib", 1 << 30}, {"tib", 1 << 40}, {"pib", 1 << 50},
		{"kb", 1000}, {"mb", 1000 * 1000}, {"gb", 1000 * 1000 * 1000}, {"tb", 1000 * 1000 * 1000 * 1000}, {"pb", 1000 * 1000 * 1000 * 1000 * 1000},
		{"k", 1 << 10}, {"m", 1 << 20}, {"g", 1 << 30}, {"t", 1 << 40}, {"p", 1 << 50},
		{"b", 1},
	}
	factor := uint64(1)
	number := text
	for _, unit := range units {
		if strings.HasSuffix(text, unit.suffix) {
			factor = unit.factor
			number = strings.TrimSpace(strings.TrimSuffix(text, unit.suffix))
			break
		}
	}
	if number == "" || strings.HasPrefix(number, "-") {
		return 0, errors.New("必须是非负数字，例如 100GiB")
	}
	valueFloat, err := strconv.ParseFloat(number, 64)
	if err != nil || math.IsNaN(valueFloat) || math.IsInf(valueFloat, 0) {
		return 0, fmt.Errorf("无效容量 %q", value)
	}
	if valueFloat < 0 || valueFloat > float64(math.MaxInt64)/float64(factor) {
		return 0, fmt.Errorf("容量超出 int64 范围: %q", value)
	}
	result := valueFloat * float64(factor)
	if result > float64(math.MaxInt64) {
		return 0, fmt.Errorf("容量超出 int64 范围: %q", value)
	}
	return int64(result), nil
}

// WriteNew publishes a complete 0600 file without replacing an existing name.
// Parent directories, file bytes and the final directory entry are durable.
func WriteNew(path string, data []byte) error {
	if err := utils.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".compactfs-setup-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if n, err := file.Write(data); err != nil || n != len(data) {
		_ = file.Close()
		if err == nil {
			err = io.ErrShortWrite
		}
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	// Link publishes a fully synced file without replacing any existing target.
	if err := os.Link(file.Name(), path); err != nil {
		return fmt.Errorf("创建配置（拒绝覆盖）: %w", err)
	}
	return utils.SyncDir(filepath.Dir(path))
}
