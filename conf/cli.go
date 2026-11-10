package conf

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ConfigArgument returns an explicit configuration argument for commands that create it.
func ConfigArgument(args []string) string {
	for i, arg := range args {
		if arg == "-config" || arg == "--config" || arg == "-c" || arg == "--c" {
			if i+1 < len(args) {
				return args[i+1]
			}
		}
		for _, prefix := range []string{"-config=", "--config=", "-c=", "--c="} {
			if strings.HasPrefix(arg, prefix) {
				return strings.TrimPrefix(arg, prefix)
			}
		}
	}
	return ""
}

// EnsureFile creates a missing private configuration file without truncating an existing one.
func EnsureFile(path string) error {
	if path == "" {
		return errors.New("config path is empty")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	return file.Close()
}

// FormatBytes renders CLI byte counts with binary units.
func FormatBytes(value int64) string {
	if value < 0 {
		return "0 B"
	}
	units := []string{"B", "KiB", "MiB", "GiB", "TiB", "PiB"}
	amount := float64(value)
	unit := 0
	for amount >= 1024 && unit < len(units)-1 {
		amount /= 1024
		unit++
	}
	if unit == 0 {
		return fmt.Sprintf("%d B", value)
	}
	return fmt.Sprintf("%.2f %s", amount, units[unit])
}

// OverrideArguments inserts generated options before the first literal -- delimiter.
func OverrideArguments(args []string, overrides ...string) []string {
	end := len(args)
	for i, arg := range args {
		if arg == "--" {
			end = i
			break
		}
	}
	result := append([]string(nil), args[:end]...)
	result = append(result, overrides...)
	return append(result, args[end:]...)
}
