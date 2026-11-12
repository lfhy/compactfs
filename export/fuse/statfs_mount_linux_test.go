//go:build linux

package fuse

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

// Only mounts this test's new directories. No existing mount or device is changed.
func TestMountedStatfsVisibleInDF(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to exercise kernel statfs and df")
	}
	df, err := exec.LookPath("df")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, mode string
		array      bool
		quota      int64
		used       uint64
	}{
		{name: "local-physical", mode: "physical"},
		{name: "same-filesystem-raid0-physical", mode: "physical", array: true},
		{name: "local-default-logical", used: 4097},
		{name: "same-filesystem-raid0-logical", mode: "logical", array: true},
		{name: "one-byte-quota", quota: 1, used: 1},
		{name: "physical-with-quota", mode: "physical", quota: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			work := t.TempDir()
			leaf := filepath.Join(work, "member0")
			local, err := backend.NewLocal(leaf)
			if err != nil {
				t.Fatal(err)
			}
			var objects backend.Backend = local
			if test.array {
				config := backend.ArrayConfig{ID: "mounted-statfs", Level: "raid0", TempDir: filepath.Join(work, "spool"), Members: []backend.MemberConfig{
					{ID: "member0", Type: "local", Path: leaf},
					{ID: "member1", Type: "local", Path: filepath.Join(work, "member1")},
				}}
				objects, err = config.Open(context.Background())
				if err != nil {
					t.Fatal(err)
				}
			}
			options := []option.Option{option.WithChunks(&chunk.Store{Backend: objects, Codec: codec.Raw{}})}
			if test.mode != "" {
				options = append(options, option.WithStatFSMode(test.mode))
			}
			if test.quota > 0 {
				options = append(options, option.WithQuotaBytes(test.quota))
			}
			root, _ := metadataFixture(t, options...)
			mountpoint := filepath.Join(work, "mnt")
			if err := os.Mkdir(mountpoint, 0o700); err != nil {
				t.Fatal(err)
			}
			fsName := "cpfs-statfs-" + test.name
			server, err := Mount(root.FS, mountpoint, Options{Mount: gofuse.MountOptions{FsName: fsName, Name: "compactfs-statfs"}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := server.Unmount(); err != nil {
					t.Error(err)
				}
				server.Wait()
			}()
			if test.used > 0 {
				file, err := os.Create(filepath.Join(mountpoint, "logical-file"))
				if err != nil {
					t.Fatal(err)
				}
				data := make([]byte, int(test.used))
				_, writeErr := file.Write(data)
				syncErr := file.Sync()
				closeErr := file.Close()
				if writeErr != nil || syncErr != nil || closeErr != nil {
					t.Fatalf("write logical usage: write=%v fsync=%v close=%v", writeErr, syncErr, closeErr)
				}
			}
			var before, got, after unix.Statfs_t
			if err := unix.Statfs(leaf, &before); err != nil {
				t.Fatal(err)
			}
			if err := unix.Statfs(mountpoint, &got); err != nil {
				t.Fatal(err)
			}
			if err := unix.Statfs(leaf, &after); err != nil {
				t.Fatal(err)
			}
			unit := func(stats unix.Statfs_t) uint64 {
				if stats.Frsize != 0 {
					return uint64(stats.Frsize)
				}
				return uint64(stats.Bsize)
			}
			if got.Namelen != 255 || got.Blocks == 0 || got.Bavail > got.Bfree || got.Bfree > got.Blocks {
				t.Fatalf("invalid mounted capacity: %+v", got)
			}
			if test.mode == "physical" {
				if got.Bsize != 4096 || got.Frsize != 4096 {
					t.Fatalf("physical accounting unit: %+v", got)
				}
				want := before.Blocks * unit(before) / 4096
				if after.Blocks*unit(after)/4096 != want || got.Blocks != want {
					t.Fatalf("filesystem capacity duplicated or changed: mounted=%d before=%d after=%d", got.Blocks, want, after.Blocks*unit(after)/4096)
				}
			} else {
				if got.Bsize != 4096 || got.Frsize != 1 || got.Files != 0 || got.Ffree != 0 {
					t.Fatalf("logical accounting unit/inodes: %+v", got)
				}
				if got.Blocks-got.Bfree != test.used {
					t.Fatalf("logical Used includes other filesystem usage: got=%d want=%d", got.Blocks-got.Bfree, test.used)
				}
				if test.quota > 0 && (got.Blocks != uint64(test.quota) || got.Bfree != uint64(test.quota)-test.used) {
					t.Fatalf("byte quota lost through kernel statfs: %+v", got)
				}
			}
			if test.quota == 0 || test.mode == "physical" {
				for _, field := range []struct {
					name               string
					before, got, after uint64
				}{
					{"free", before.Bfree * unit(before), got.Bfree * unit(got), after.Bfree * unit(after)},
					{"available", before.Bavail * unit(before), got.Bavail * unit(got), after.Bavail * unit(after)},
				} {
					if field.got < min(field.before, field.after) || field.got > max(field.before, field.after) {
						// Other users of the same filesystem can allocate and free
						// between samples; only its total is stable for this test.
						t.Logf("concurrent %s space changed between samples: before=%d got=%d after=%d", field.name, field.before, field.got, field.after)
					}
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			for _, args := range [][]string{{"-Th"}, {"-B1", "-T"}} {
				command := exec.CommandContext(ctx, df, args...)
				command.Env = append(os.Environ(), "LC_ALL=C")
				output, err := command.CombinedOutput()
				if err != nil {
					t.Fatalf("df %v default list: %v\n%s", args, err, output)
				}
				found := false
				for _, line := range strings.Split(string(output), "\n") {
					fields := strings.Fields(line)
					if len(fields) < 7 || fields[0] != fsName || fields[len(fields)-1] != mountpoint {
						continue
					}
					found = true
					if args[0] == "-B1" && test.mode != "physical" {
						used, err := strconv.ParseUint(fields[3], 10, 64)
						if err != nil || used != test.used {
							t.Fatalf("df logical Used=%q want=%d: %v\n%s", fields[3], test.used, err, line)
						}
					}
				}
				if !found {
					t.Fatalf("default df %v omitted active mount %s:\n%s", args, mountpoint, output)
				}
			}
		})
	}
}
