//go:build linux

package umount

import (
	"os"
	"path/filepath"
	"testing"

	setupcmd "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/conf"
)

func TestUnmountSelectsConfiguredOrPositionalPath(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	point := filepath.Join(root, "point")
	other := filepath.Join(root, "other")
	for _, p := range []string{point, other} {
		if err := os.Mkdir(p, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	config, _ := conf.DefaultPath()
	createServiceConfig(t, config, "--mountpoint", point)
	for _, args := range [][]string{nil, {"-c", config}, {"--config", config}} {
		command := &Command{}
		if err := command.Init(args...); err != nil || command.mountpoint != point {
			t.Fatalf("config mountpoint lost: %v %v", args, err)
		}
	}
	command := &Command{}
	if err := command.Init("-c", config, other); err != nil || command.mountpoint != other {
		t.Fatalf("positional mountpoint did not override: %v", err)
	}
	link := filepath.Join(root, "alias")
	if err := os.Symlink(other, link); err != nil {
		t.Fatal(err)
	}
	if err := command.Init(link); err != nil || command.mountpoint != other {
		t.Fatalf("symlink mountpoint not resolved: %v", err)
	}
	if err := command.Run(); err == nil {
		t.Fatal("ordinary directory accepted as a compactfs mount")
	}
	for _, args := range [][]string{{"-c", config, "--timeout", "0"}, {point, other}, {"-c", filepath.Join(root, "missing"), point}} {
		if err := (&Command{}).Init(args...); err == nil {
			t.Fatalf("accepted invalid unmount args: %v", args)
		}
	}
}

func TestUnmountMountInfoIdentityAndEscapes(t *testing.T) {
	table := "10 1 0:10 / /mnt/cpfs\\040space\\134slash rw - fuse.compactfs compactfs rw\n" +
		"11 1 0:11 / /mnt/cpfs-kernel rw - cpfs compactfs rw\n" +
		"12 1 0:12 / /mnt/other rw - fuse.jwanfs model rw\n" +
		"13 1 8:1 / /data1 rw - xfs /dev/nvme3n1 rw\n"
	info, ok := findFuseMount(table, `/mnt/cpfs space\slash`)
	if !ok || info.id != "10" || info.kind != "fuse.compactfs" || info.source != "compactfs" {
		t.Fatalf("escaped mountpoint lost: %#v %v", info, ok)
	}
	if info, ok := findFuseMount(table, "/mnt/cpfs-kernel"); !ok || info.kind != "cpfs" || info.source != "compactfs" {
		t.Fatalf("cpfs mount not recognized: %#v %v", info, ok)
	}
	if _, ok := findFuseMount(table, "/mnt"); ok {
		t.Fatal("accepted ancestor as mountpoint")
	}
	if info, ok := findFuseMount(table, "/mnt/other"); !ok || info.kind == "fuse.compactfs" {
		t.Fatal("different FUSE filesystem confused with compactfs")
	}
}

func createServiceConfig(t *testing.T, path string, extra ...string) {
	t.Helper()
	setup := setupcmd.New()
	args := append([]string{"--yes", "--config-only", "-c", path}, extra...)
	if err := setup.Init(args...); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
}
