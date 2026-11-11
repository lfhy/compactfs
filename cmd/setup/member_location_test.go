package setup

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetupRejectsUnsupportedMemberLocationWithoutPublishing(t *testing.T) {
	for _, level := range []string{"single", "raid0"} {
		for _, configOnly := range []bool{false, true} {
			mode := "initialize"
			if configOnly {
				mode = "config-only"
			}
			for _, location := range []string{"spdk:/native.sock", "SPDK:~/native.sock", "unknown:/objects"} {
				t.Run(level+"/"+mode+"/"+location, func(t *testing.T) {
					root := t.TempDir()
					t.Chdir(root)
					file := filepath.Join(root, "configuration", "volume.toml")
					state := filepath.Join(root, "state")
					members := location
					if level != "single" {
						members = filepath.Join(root, "local-member") + "," + location
					}
					args := []string{"--yes", "-c", file, "--root", state, "--level", level, "--members", members}
					if configOnly {
						args = append(args, "--config-only")
					}
					command := New()
					if err := command.Init(args...); err != nil {
						t.Fatal(err)
					}
					if err := command.run(strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "不支持的成员位置") {
						t.Fatalf("unsupported member location: %v", err)
					}
					entries, err := os.ReadDir(root)
					if err != nil {
						t.Fatal(err)
					}
					if len(entries) != 0 {
						t.Fatalf("invalid setup created configuration or storage: %v", entries)
					}
				})
			}
		}
	}
}
