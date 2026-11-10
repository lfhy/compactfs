package mount

import (
	setupcmd "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func fakeCrontab(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	state := filepath.Join(root, "table")
	t.Setenv("CPFS_TEST_CRONTAB", state)
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
	script := `#!/bin/sh
case "$1" in
  -l)
    if [ "$CPFS_TEST_CRON_READ_FAIL" = 1 ]; then
      echo 'permission denied' >&2; exit 1
    fi
    if [ ! -f "$CPFS_TEST_CRONTAB" ]; then
      echo 'no crontab for test-user' >&2; exit 1
    fi
    cat "$CPFS_TEST_CRONTAB";;
  -)
    if [ "$CPFS_TEST_CRON_WRITE_FAIL" = 1 ]; then
      echo 'install rejected' >&2; exit 1
    fi
    cat > "$CPFS_TEST_CRONTAB"
    echo write >> "$CPFS_TEST_CRONTAB.writes";;
  *) exit 2;;
esac
`
	if err := os.WriteFile(filepath.Join(root, "crontab"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return state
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

func TestAutoMountFlagAndOneShotOverrides(t *testing.T) {
	state := fakeCrontab(t)
	config := filepath.Join(filepath.Dir(state), "quote ' percent% slash\\.toml")
	createServiceConfig(t, config, "-auto-mount")
	table, _ := os.ReadFile(state)
	if strings.Count(string(table), "@reboot ") != 1 {
		t.Fatal("new did not register startup")
	}
	command := &Command{}
	if err := command.Init("-c", config, "-auto-mount", "--new-volume", "--foreground", "--", "/mnt/point"); err != nil {
		t.Fatal(err)
	}
	if command.bootEntry == nil || !command.Foreground {
		t.Fatal("auto-mount or foreground flag lost")
	}
	args := conf.OverrideArguments(command.args, "--config="+config, "--daemon=true", "--foreground=false", "--auto-mount=false", "--new-volume=false")
	child := &Command{}
	if err := child.Init(args...); err != nil {
		t.Fatal(err)
	}
	_, parsed, err := storage.ParseMount("compactfs mount", args, conf.GatewayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	newVolume := parsed.Lookup("new-volume").Value.String() == "true"
	if child.AutoMount || child.bootEntry != nil || newVolume || child.Foreground || !child.Daemon || child.Mountpoint != "/mnt/point" {
		t.Fatal("boot command repeats one-shot effects or loses positional mountpoint")
	}
	if err := command.Init("-c", config, "--auto-mount=false"); err != nil || command.bootEntry != nil {
		t.Fatalf("explicit false registered: %v", err)
	}
}
