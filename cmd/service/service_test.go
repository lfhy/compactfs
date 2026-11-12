package service

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	setupcmd "github.com/lfhy/compactfs/cmd/setup"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/conf"
)

func TestServiceEnableDisablePreservesOtherJobs(t *testing.T) {
	state := fakeCrontab(t)
	config, _ := conf.DefaultPath()
	createServiceConfig(t, config, "--direct-io")
	original := "# user job\nSHELL=/bin/sh\n10 3 * * * /usr/bin/true\n"
	if err := os.WriteFile(state, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		command := &Command{}
		if err := command.Init("enable"); err != nil {
			t.Fatal(err)
		}
		if err := command.run(io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	table, _ := os.ReadFile(state)
	if !bytes.HasPrefix(table, []byte(original)) || strings.Count(string(table), "@reboot ") != 1 || !strings.Contains(string(table), serviceMarker(config)) {
		t.Fatalf("existing jobs lost or duplicate mount: %s", table)
	}
	writes, _ := os.ReadFile(state + ".writes")
	if string(writes) != "write\n" {
		t.Fatalf("idempotent enable rewrote table: %q", writes)
	}
	second := filepath.Join(filepath.Dir(state), "another.toml")
	createServiceConfig(t, second)
	if err := runServiceCommand([]string{"enable", "-c", second}); err != nil {
		t.Fatal(err)
	}
	// Disable is independent of config validity and never opens the database.
	if err := os.Remove(config); err != nil {
		t.Fatal(err)
	}
	if err := runServiceCommand([]string{"disable"}); err != nil {
		t.Fatal(err)
	}
	table, _ = os.ReadFile(state)
	if strings.Contains(string(table), serviceMarker(config)) || !strings.Contains(string(table), serviceMarker(second)) || !bytes.HasPrefix(table, []byte(original)) {
		t.Fatalf("disable affected another volume or user job: %s", table)
	}
	if err := runServiceCommand([]string{"disable", "--config", second}); err != nil {
		t.Fatal(err)
	}
	table, _ = os.ReadFile(state)
	if string(table) != original {
		t.Fatalf("unrelated table changed: %q", table)
	}
}

func TestServiceNoCrontabAndErrors(t *testing.T) {
	state := fakeCrontab(t)
	config, _ := conf.DefaultPath()
	createServiceConfig(t, config)
	if err := runServiceCommand([]string{"enable"}); err != nil {
		t.Fatal(err)
	}
	original, _ := os.ReadFile(state)
	for _, variable := range []string{"CPFS_TEST_CRON_READ_FAIL", "CPFS_TEST_CRON_WRITE_FAIL"} {
		t.Run(variable, func(t *testing.T) {
			t.Setenv(variable, "1")
			if err := runServiceCommand([]string{"disable"}); err == nil {
				t.Fatal("crontab error ignored")
			}
			now, _ := os.ReadFile(state)
			if !bytes.Equal(now, original) {
				t.Fatal("failed registration overwrote existing jobs")
			}
		})
	}
	if err := runServiceCommand([]string{"enable", "-c", filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("enabled missing config")
	}
	if err := os.WriteFile(config, []byte("[invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runServiceCommand([]string{"enable"}); err == nil {
		t.Fatal("enabled invalid config")
	}
	now, _ := os.ReadFile(state)
	if !bytes.Equal(now, original) {
		t.Fatal("failed validation changed existing jobs")
	}
}

func runServiceCommand(args []string) error {
	command := &Command{}
	if err := command.Init(args...); err != nil {
		return err
	}
	return command.Run()
}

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

func serviceMarker(config string) string {
	return fmt.Sprintf("# compactfs-auto-mount:%x", sha256.Sum256([]byte(config)))
}

func TestServiceArgumentValidation(t *testing.T) {
	for _, args := range [][]string{nil, {"unknown"}, {"enable", "extra"}} {
		if err := (&Command{}).Init(args...); err == nil {
			t.Fatalf("accepted invalid service args: %v", args)
		}
	}
}
