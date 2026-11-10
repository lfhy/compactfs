package automount

import (
	"os"
	"os/exec"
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
		if _, err := Prepare(config, []string{bad}); err == nil {
			t.Fatal("accepted cron command injection")
		}
	}
}
