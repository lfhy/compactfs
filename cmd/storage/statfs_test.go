package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
)

func TestStatFSModeCLIAndConfigScopes(t *testing.T) {
	for _, block := range []bool{false, true} {
		name := "mount"
		if block {
			name = "blk"
		}
		t.Run(name, func(t *testing.T) {
			parse := func(config string, extra ...string) (*Profile, error) {
				args := append([]string{"--config", config}, extra...)
				if block {
					command := new(blkCommand)
					err := command.Init(args...)
					return command.storage, err
				}
				command := new(mountCommand)
				err := command.Init(append(args, "/unused")...)
				return command.opts, err
			}
			profile, err := parse(emptyConfig(t))
			if err != nil || profile.statFSMode != "logical" {
				t.Fatalf("default mode: profile=%+v error=%v", profile, err)
			}
			config := filepath.Join(t.TempDir(), "scopes.toml")
			for _, mode := range []string{"logical", "physical"} {
				other := "physical"
				if mode == other {
					other = "logical"
				}
				mountMode, blockMode := mode, other
				if block {
					mountMode, blockMode = other, mode
				}
				content := "[storage]\nstatfs_mode='" + mountMode + "'\n[block.storage]\nstatfs_mode='" + blockMode + "'\n"
				if err := os.WriteFile(config, []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
				profile, err = parse(config)
				if err != nil || profile.statFSMode != mode {
					t.Fatalf("config scope: mode=%q profile=%+v error=%v", mode, profile, err)
				}
				profile, err = parse(config, "--statfs-mode", " "+strings.ToUpper(other)+" ")
				if err != nil || profile.statFSMode != other {
					t.Fatalf("CLI precedence: mode=%q profile=%+v error=%v", other, profile, err)
				}
			}
			if _, err := parse(config, "--statfs-mode", "unknown"); err == nil || !strings.Contains(err.Error(), "statfs-mode") {
				t.Fatalf("invalid CLI mode accepted: %v", err)
			}
			if err := os.WriteFile(config, []byte("[storage]\nstatfs_mode='unknown'\n[block.storage]\nstatfs_mode='unknown'\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := parse(config); err == nil || !strings.Contains(err.Error(), "statfs-mode") {
				t.Fatalf("invalid TOML mode accepted: %v", err)
			}
		})
	}
}

func TestStatFSModeReachesSharedStorageRuntime(t *testing.T) {
	for _, block := range []bool{false, true} {
		for _, mode := range []string{"logical", "physical"} {
			name := "mount/" + mode
			if block {
				name = "blk/" + mode
			}
			t.Run(name, func(t *testing.T) {
				args := []string{"--config", emptyConfig(t), "--backend-type", "memory", "--metadata", filepath.Join(t.TempDir(), "metadata.db"),
					"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
					"--quota", "1MiB", "--statfs-mode", mode}
				var profile *Profile
				if block {
					command := new(blkCommand)
					if err := command.Init(args...); err != nil {
						t.Fatal(err)
					}
					profile = command.storage
				} else {
					command := new(mountCommand)
					if err := command.Init(append(args, "/unused")...); err != nil {
						t.Fatal(err)
					}
					profile = command.opts
				}
				runtime, err := Open(profile)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := runtime.Close(); err != nil {
						t.Error(err)
					}
				}()
				stats, err := runtime.FileSystem.StatFS(context.Background())
				if mode == "physical" {
					if !errors.Is(err, backend.ErrNotSupported) {
						t.Fatalf("memory backend has no physical capacity; got %+v, %v", stats, err)
					}
				} else if err != nil || stats.TotalBytes != 1<<20 || stats.FreeBytes != 1<<20 {
					t.Fatalf("logical quota was not applied: %+v, %v", stats, err)
				}
			})
		}
	}
}
