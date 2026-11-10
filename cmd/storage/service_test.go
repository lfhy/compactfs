package storage

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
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
	setup := &setupCommand{}
	args := append([]string{"--yes", "--config-only", "-c", path}, extra...)
	if err := setup.Init(args...); err != nil {
		t.Fatal(err)
	}
	if err := setup.run(strings.NewReader(""), io.Discard); err != nil {
		t.Fatal(err)
	}
}

func TestServiceEnableDisablePreservesOtherJobs(t *testing.T) {
	state := fakeCrontab(t)
	config, _ := cmdconfig.DefaultPath()
	createServiceConfig(t, config)
	original := "# user job\nSHELL=/bin/sh\n10 3 * * * /usr/bin/true\n"
	if err := os.WriteFile(state, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		command := &serviceCommand{}
		if err := command.Init("enable"); err != nil {
			t.Fatal(err)
		}
		if err := command.run(io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	table, _ := os.ReadFile(state)
	if !bytes.HasPrefix(table, []byte(original)) || strings.Count(string(table), "@reboot ") != 1 || !strings.Contains(string(table), autoMountMarker(config)) {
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
	if strings.Contains(string(table), autoMountMarker(config)) || !strings.Contains(string(table), autoMountMarker(second)) || !bytes.HasPrefix(table, []byte(original)) {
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
	config, _ := cmdconfig.DefaultPath()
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

func TestAutoMountFlagAndOneShotOverrides(t *testing.T) {
	state := fakeCrontab(t)
	config := filepath.Join(filepath.Dir(state), "quote ' percent% slash\\.toml")
	createServiceConfig(t, config, "-auto-mount")
	table, _ := os.ReadFile(state)
	if strings.Count(string(table), "@reboot ") != 1 {
		t.Fatal("new did not register startup")
	}
	command := &mountCommand{}
	if err := command.Init("-c", config, "-auto-mount", "--new-volume", "--foreground", "--", "/mnt/point"); err != nil {
		t.Fatal(err)
	}
	if command.bootEntry == nil || !command.opts.foreground {
		t.Fatal("auto-mount or foreground flag lost")
	}
	args := mountOverrides(command.args, "--config="+config, "--daemon=true", "--foreground=false", "--auto-mount=false", "--new-volume=false")
	child := &mountCommand{}
	if err := child.Init(args...); err != nil {
		t.Fatal(err)
	}
	if child.autoMount || child.bootEntry != nil || child.opts.newVolume || child.opts.foreground || !child.opts.daemon || child.opts.mountpoint != "/mnt/point" {
		t.Fatal("boot command repeats one-shot effects or loses positional mountpoint")
	}
	if err := command.Init("-c", config, "--auto-mount=false"); err != nil || command.bootEntry != nil {
		t.Fatalf("explicit false registered: %v", err)
	}
	for _, args := range [][]string{nil, {"unknown"}, {"enable", "extra"}} {
		if err := (&serviceCommand{}).Init(args...); err == nil {
			t.Fatalf("accepted invalid service args: %v", args)
		}
	}
}

// This follows Cronie's command preprocessing: escaped percent is unescaped,
// unescaped percent terminates the command before the shell ever sees it.
func cronShellCommand(t *testing.T, value string) string {
	t.Helper()
	var output strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\\' && i+1 < len(value) {
			i++
			if value[i] != '%' {
				output.WriteByte('\\')
			}
			output.WriteByte(value[i])
		} else if value[i] == '%' {
			t.Fatal("unescaped cron percent would split command")
		} else {
			output.WriteByte(value[i])
		}
	}
	return output.String()
}

func TestCronShellQuoting(t *testing.T) {
	fakeCrontab(t)
	for _, value := range []string{"plain", "with spaces", "quote'and\"double", `cash$() backtick` + "`", `slash\%percent`, "%%", `\`, ""} {
		command := cronShellCommand(t, cronQuote(value))
		result, err := exec.Command("/bin/sh", "-c", "printf '%s' "+command).Output()
		if err != nil || string(result) != value {
			t.Fatalf("cron/shell changed %q to %q: %v", value, result, err)
		}
	}
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"line\nbreak", "carriage\rreturn", "nul\x00end"} {
		if _, err := prepareAutoMount(config, []string{bad}); err == nil {
			t.Fatal("accepted cron command injection")
		}
	}
}

func runServiceCommand(args []string) error {
	command := &serviceCommand{}
	if err := command.Init(args...); err != nil {
		return err
	}
	return command.Run()
}
