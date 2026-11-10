package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestDefaultPath(t *testing.T) {
	path, err := DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(filepath.ToSlash(path), "/.compactfs/config.toml") {
		t.Fatalf("default config path = %q", path)
	}
	for range 2 {
		home := t.TempDir()
		t.Setenv("HOME", home)
		path, err := DefaultPath()
		if err != nil || path != filepath.Join(home, ".compactfs", "config.toml") {
			t.Fatalf("home-specific path = %q, %v", path, err)
		}
		if ExpandUser("~") != home || ExpandUser("~/nested/a") != filepath.Join(home, "nested", "a") || ExpandUser("~other/a") != "~other/a" {
			t.Fatal("user expansion changed an unrelated path or cached an old home")
		}
	}
}

func TestParseBytes(t *testing.T) {
	tests := []struct {
		input string
		want  int64
	}{
		{"0", 0},
		{"1KiB", 1 << 10},
		{"1.5GiB", 3 * (1 << 29)},
		{"2GB", 2 * 1000 * 1000 * 1000},
		{"unlimited", 0},
	}
	for _, test := range tests {
		got, err := ParseBytes(test.input)
		if err != nil || got != test.want {
			t.Errorf("ParseBytes(%q) = %d, %v; want %d", test.input, got, err, test.want)
		}
	}
	for _, value := range []string{"-1GiB", "huge", "NaN", "Inf", "1EiB"} {
		if _, err := ParseBytes(value); err == nil {
			t.Fatalf("invalid quota %q was accepted", value)
		}
	}
}

func TestWriteNewPublishesPrivateFileAndPreservesExistingTarget(t *testing.T) {
	directory := filepath.Join(t.TempDir(), "new", "nested")
	path := filepath.Join(directory, "config.toml")
	body := []byte("[storage]\npath='complete'\n")
	if err := WriteNew(path, body); err != nil {
		t.Fatal(err)
	}
	for target, mode := range map[string]os.FileMode{path: 0600, directory: 0700, filepath.Dir(directory): 0700} {
		info, err := os.Stat(target)
		if err != nil || info.Mode().Perm() != mode {
			t.Fatalf("permissions for %s: %v, %v", target, info, err)
		}
	}
	if err := WriteNew(path, []byte("overwrite")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing destination accepted: %v", err)
	}
	link := filepath.Join(directory, "symlink.toml")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if err := WriteNew(link, []byte("overwrite through link")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing symlink accepted: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(body) {
		t.Fatalf("existing file changed: %q, %v", got, err)
	}
	if matches, _ := filepath.Glob(filepath.Join(directory, ".compactfs-setup-*")); len(matches) != 0 {
		t.Fatalf("publication left temporary files: %v", matches)
	}
}

func TestWriteNewConcurrentPublishHasOneCompleteWinner(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "winner.toml")
	const writers = 8
	start := make(chan struct{})
	errorsByWriter := make([]error, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errorsByWriter[i] = WriteNew(path, []byte(strings.Repeat(fmt.Sprintf("writer-%d\n", i), 1024)))
		}()
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range errorsByWriter {
		if err == nil {
			if winner != -1 {
				t.Fatal("multiple writers published the same new path")
			}
			winner = i
		} else if !errors.Is(err, os.ErrExist) {
			t.Fatalf("writer %d: %v", i, err)
		}
	}
	got, err := os.ReadFile(path)
	if winner == -1 || err != nil || string(got) != strings.Repeat(fmt.Sprintf("writer-%d\n", winner), 1024) {
		t.Fatalf("partial or unknown publication winner=%d size=%d err=%v", winner, len(got), err)
	}
	if matches, _ := filepath.Glob(filepath.Join(directory, ".compactfs-setup-*")); len(matches) != 0 {
		t.Fatalf("concurrent publication left temporary files: %v", matches)
	}
}
