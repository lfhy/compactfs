package history

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	mountcli "github.com/lfhy/compactfs/cmd/mount"
	setupcli "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/storage"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestHistoryCLIConfigRecoveryAndOwnership(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	config := filepath.Join(root, "volume.toml")
	setup := setupcli.New()
	if err := setup.Init("--yes", "--config-only", "-c", config, "--root", filepath.Join(root, "state"), "--codec", "gzip", "--history", "--history-max-versions", "12", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", config, "--worker-mode", "local"); err != nil {
		t.Fatal(err)
	}
	history, err := mount.Profile.HistoryConfig()
	if err != nil || history.MaxVersions != 12 {
		t.Fatal("setup lost history")
	}
	runtime, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	f, err := runtime.FileSystem.CreateFile(ctx, 1, "notes", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, []byte("original notes"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(ctx, []byte("overwritten!!!"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(ctx); err != nil {
		t.Fatal(err)
	}
	list := &Command{}
	if err := list.Init("list", "-c", config, "--path", "/notes", "--json"); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := list.run(&out); err == nil {
		t.Fatal("history bypassed active writer")
	}
	if err := runtime.FileSystem.Remove(ctx, f.Inode()); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	if err := list.run(&out); err != nil {
		t.Fatal(err)
	}
	var rows []historyRow
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[1].Operation != "write" || rows[2].Operation != "unlink" {
		t.Fatal(rows)
	}
	restore := &Command{}
	if err := restore.Init("rollback", "-c", config, "--version", fmt.Sprint(rows[1].ID), "--to", "/recovered/notes", "--parents"); err != nil {
		t.Fatal(err)
	}
	if err := restore.run(&bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if err := restore.run(&bytes.Buffer{}); err == nil {
		t.Fatal("restore overwrote target without --replace")
	}
	if err := restore.Init("restore", "-c", config, "--version", fmt.Sprint(rows[1].ID), "--to", "/recovered/notes", "--replace"); err != nil {
		t.Fatal(err)
	}
	if err := restore.run(&bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"status", "show", "checkpoint", "prune"} {
		c := &Command{}
		args := []string{action, "-c", config, "--json"}
		switch action {
		case "show":
			args = append(args, "--version", fmt.Sprint(rows[1].ID))
		case "checkpoint":
			args = append(args, "--path", "/recovered/notes", "--label", "ready")
		}
		if err := c.Init(args...); err != nil {
			t.Fatal(err)
		}
		if err := c.run(&bytes.Buffer{}); err != nil {
			t.Fatal(action, err)
		}
	}
	runtime, err = storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	dir, err := runtime.FileSystem.Namespace().Lookup(1, "recovered")
	if err != nil {
		t.Fatal(err)
	}
	gotFile, err := runtime.FileSystem.OpenFile(ctx, dir.Inode, "notes")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len("original notes"))
	if _, err := gotFile.ReadAt(ctx, got, 0); err != nil {
		t.Fatal(err)
	}
	if string(got) != "original notes" {
		t.Fatal(string(got))
	}
	if err := gotFile.Close(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryJournalSetupAndValidation(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "journal.toml")
	setup := setupcli.New()
	if err := setup.Init("--yes", "--config-only", "-c", config, "--root", filepath.Join(root, "state"), "--history", "--history-mode", "journal", "--history-journal-bytes", "8MiB"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", config); err != nil {
		t.Fatal(err)
	}
	history, err := mount.Profile.HistoryConfig()
	if err != nil || history.Mode != "journal" || history.JournalBytes != 8<<20 {
		t.Fatal(history, err)
	}
	for _, args := range [][]string{{"--history-mode", "bad"}, {"--history-journal-bytes", "4"}, {"--history", "--history-mode", "journal", "--writeback=false"}} {
		if err := (mountcli.New(conf.GatewayOptions{})).Init(args...); err == nil {
			t.Fatal("accepted", args)
		}
	}
}

func TestHistoryStorageScopesOverridesAndValidation(t *testing.T) {
	root := t.TempDir()
	config := filepath.Join(root, "config.toml")
	text := "[storage.history]\nenabled=true\nmax_versions=9\nmax_age='24h'\nmax_bytes='8MiB'\n[block.storage.history]\nenabled=false\nmax_versions=3\n"
	if err := os.WriteFile(config, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", config, "/unused", "--history=false", "--history-max-versions", "7"); err != nil {
		t.Fatal(err)
	}
	history, err := mount.Profile.HistoryConfig()
	if err != nil || history.MaxVersions != 7 {
		t.Fatal("CLI override lost")
	}
	block, flags, err := storage.Flags("compactfs blk", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := flags.Parse([]string{"-c", config}); err != nil {
		t.Fatal(err)
	}
	history, err = block.HistoryConfig()
	if err != nil || flags.Lookup("history").Value.String() != "false" || history.MaxVersions != 3 {
		t.Fatal("storage scopes leaked", history, err)
	}
	_, mountFlags, err := storage.ParseMount("compactfs mount", []string{"-c", config, "/unused", "--history=false", "--history-max-versions", "7"}, conf.GatewayOptions{})
	if err != nil || mountFlags.Lookup("history").Value.String() != "false" {
		t.Fatal("CLI history override lost", err)
	}

	for _, args := range [][]string{{"--history-max-versions", "-1"}, {"--history-max-age", "-1s"}, {"--history-max-bytes", "bad"}} {
		c := mountcli.New(conf.GatewayOptions{})
		if err := c.Init(append([]string{"-c", config, "/unused"}, args...)...); err == nil {
			t.Fatal("invalid retention accepted", args)
		}
	}
	c := &Command{}
	missing := filepath.Join(root, "missing.db")
	if err := c.Init("rollback", "--metadata", missing, "--version", "1"); err != nil {
		t.Fatal(err)
	}
	if err := c.run(&bytes.Buffer{}); err == nil {
		t.Fatal("created missing metadata")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatal("maintenance created metadata")
	}
}

func TestHistoryVersionCommandsRequireVersion(t *testing.T) {
	for _, action := range []string{"show", "restore", "rollback"} {
		if err := (&Command{}).Init(action, "-c", filepath.Join(t.TempDir(), "missing.toml")); err == nil {
			t.Fatalf("%s accepted a missing version", action)
		}
	}
}

func TestHistoryPathArguments(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"list", "/docs", "-c", config},
		{"versions", "-c", config, "/docs"},
		{"/docs", "-c", config},
		{"list", "--path", "/docs", "-c", config},
	} {
		c := &Command{}
		if err := c.Init(args...); err != nil || c.path != "/docs" || !c.recursive || c.action != "list" {
			t.Fatal(args, c.path, c.action, err)
		}
	}
	for _, args := range [][]string{
		{"list", "/a", "/b"}, {"list", "/a", "--path", "/b"},
		{"list", "./relative"}, {"list", "/a/../b"},
	} {
		if err := (&Command{}).Init(append(args, "-c", config)...); err == nil {
			t.Fatal("accepted invalid paths", args)
		}
	}
}

func TestHistoryDefaultConfigAndExplicitOverride(t *testing.T) {
	// Model a user's home in this test only; never edit the real default volume.
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()
	config, err := conf.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	setup := setupcli.New()
	if err := setup.Init("--yes", "--config-only", "--codec", "none", "--cache", "none", "--history"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(config); err != nil {
		t.Fatal("new did not select default config", config, err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("/unused", "--worker-mode", "local"); err != nil {
		t.Fatal(err)
	}
	runtime, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	defer runtime.Close()
	file, err := runtime.FileSystem.CreateFile(ctx, 1, "notes", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(ctx, []byte("default config volume"), 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) []byte {
		t.Helper()
		c := &Command{}
		if err := c.Init(args...); err != nil {
			t.Fatal(args, err)
		}
		if c.storage.MetadataPath() != mount.Profile.MetadataPath() {
			t.Fatal("history lost default config", c.storage.MetadataPath(), mount.Profile.MetadataPath())
		}
		var out bytes.Buffer
		if err := c.run(&out); err != nil {
			t.Fatal(args, err)
		}
		return out.Bytes()
	}
	var saved historyRow
	if err := json.Unmarshal(run("checkpoint", "/notes", "--json"), &saved); err != nil || saved.Size != int64(len("default config volume")) {
		t.Fatal(saved, err)
	}
	for _, action := range []string{"list", "versions", "status", "prune"} {
		run(action, "--json")
	}
	run("show", "/notes", "--version", fmt.Sprint(saved.ID), "--json")
	run("rollback", "/notes", "--version", fmt.Sprint(saved.ID), "--to", "/recovered")
	run("restore", "/notes", "--at", saved.Time.Format(time.RFC3339Nano), "--to", "/preview", "--dry-run")

	// An explicit -c replaces the default; CLI storage values still win over TOML.
	other := filepath.Join(t.TempDir(), "other.toml")
	otherMetadata := filepath.Join(t.TempDir(), "other.db")
	if err := os.WriteFile(other, []byte(fmt.Sprintf("[storage]\nmetadata = %q\n", otherMetadata)), 0600); err != nil {
		t.Fatal(err)
	}
	c := &Command{}
	if err := c.Init("list", "-c", other); err != nil || c.storage.MetadataPath() != otherMetadata {
		t.Fatal("explicit config did not override default", err)
	}
	cliMetadata := filepath.Join(t.TempDir(), "cli.db")
	if err := c.Init("list", "-c", other, "--metadata", cliMetadata); err != nil || c.storage.MetadataPath() != cliMetadata {
		t.Fatal("CLI did not override config", err)
	}
	if err := c.Init("list", "-c", filepath.Join(t.TempDir(), "missing.toml")); err == nil {
		t.Fatal("explicit missing config silently fell back to default")
	}
}

func TestHistoryTimeArguments(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(config, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"rollback", "/docs", "--at", "2026-11-05T12:00:00+08:00", "--dry-run"},
		{"restore", "/docs/a", "--at", "2026-11-05T04:00:00.123Z", "--recursive=false"},
	} {
		c := &Command{}
		if err := c.Init(append(args, "-c", config)...); err != nil || c.at.IsZero() {
			t.Fatal(args, err)
		}
	}
	for _, args := range [][]string{
		{"rollback", "/docs", "--at", "2026-11-05 12:00:00"},
		{"rollback", "/docs", "--at", "2026-11-05T12:00:00"},
		{"rollback", "--at", "2026-11-05T12:00:00+08:00"},
		{"rollback", "/docs", "--at", "2026-11-05T12:00:00+08:00", "--version", "1"},
		{"rollback", "/docs", "--at", "2026-11-05T12:00:00+08:00", "--inode", "2"},
		{"list", "/docs", "--at", "2026-11-05T12:00:00+08:00"},
		{"rollback", "/docs", "--version", "1", "--dry-run"},
		{"rollback", "/docs", "--at", "2026-11-05T12:00:00+08:00", "--plan-bytes", "1"},
	} {
		if err := (&Command{}).Init(append(args, "-c", config)...); err == nil {
			t.Fatal("accepted invalid time options", args)
		}
	}
}

func TestHistoryCLITimeDirectoryRoundTrip(t *testing.T) {
	ctx := context.Background()
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			config := filepath.Join(root, "volume.toml")
			mode := "backend"
			if engine == meta.EngineBolt {
				mode = "journal"
			}
			setup := setupcli.New()
			if err := setup.Init("--yes", "--config-only", "-c", config, "--root", filepath.Join(root, "state"), "--codec", "none", "--history", "--history-mode", mode, "--metadata-engine", engine); err != nil {
				t.Fatal(err)
			}
			if err := setup.Run(); err != nil {
				t.Fatal(err)
			}
			mount := mountcli.New(conf.GatewayOptions{})
			if err := mount.Init("-c", config, "--worker-mode", "local"); err != nil {
				t.Fatal(err)
			}
			runtime, err := storage.Open(mount.Profile)
			if err != nil {
				t.Fatal(err)
			}
			dir, err := runtime.FileSystem.Namespace().Create(ctx, 1, "projects", meta.KindDirectory, 0750, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := runtime.FileSystem.Namespace().Create(ctx, dir.Inode, "sub", meta.KindDirectory, 0700, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			file, err := runtime.FileSystem.CreateFile(ctx, sub.Inode, "data", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("original"), 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(); err != nil {
				t.Fatal(err)
			}
			run := func(args ...string) ([]byte, error) {
				c := &Command{}
				if err := c.Init(append(args, "-c", config)...); err != nil {
					return nil, err
				}
				var b bytes.Buffer
				err := c.run(&b)
				return b.Bytes(), err
			}
			checkpoints, err := run("checkpoint", "/projects", "--label", "wanted", "--json")
			if err != nil {
				t.Fatal(err)
			}
			decoder := json.NewDecoder(bytes.NewReader(checkpoints))
			var checkpoint historyRow
			for i := 0; i < 3; i++ {
				if err := decoder.Decode(&checkpoint); err != nil {
					t.Fatal("recursive checkpoints", err, string(checkpoints))
				}
			}
			cutoff := time.Now().UTC().Format(time.RFC3339Nano)
			runtime, err = storage.Open(mount.Profile)
			if err != nil {
				t.Fatal(err)
			}
			if err := runtime.FileSystem.Remove(ctx, file.Inode()); err != nil {
				t.Fatal(err)
			}
			if err := runtime.Close(); err != nil {
				t.Fatal(err)
			}
			data, err := run("versions", "/projects", "--json")
			var rows []historyRow
			if err != nil || json.Unmarshal(data, &rows) != nil || len(rows) != 5 {
				t.Fatal(string(data), err)
			}
			for _, action := range []string{"show", "rollback"} {
				if _, err := run(action, "/wrong", "--version", fmt.Sprint(checkpoint.ID), "--replace"); err == nil {
					t.Fatal("path mismatch ignored", action)
				}
			}
			data, err = run("rollback", "/projects", "--at", cutoff, "--to", "/copy", "--dry-run", "--json")
			var result core.HistoryRestoreResult
			if err != nil || json.Unmarshal(data, &result) != nil || len(result.Items) != 3 || result.Completed != 0 || !result.DryRun {
				t.Fatal(string(data), err)
			}
			data, err = run("rollback", "/projects", "--at", cutoff, "--to", "/copy", "--json")
			if err != nil || json.Unmarshal(data, &result) != nil || result.Completed != 3 {
				t.Fatal(string(data), err)
			}
			runtime, err = storage.Open(mount.Profile)
			if err != nil {
				t.Fatal(err)
			}
			defer runtime.Close()
			copyDir, err := historyLookup(runtime.FileSystem.Namespace(), "/copy/sub")
			if err != nil {
				t.Fatal(err)
			}
			restored, err := runtime.FileSystem.OpenFile(ctx, copyDir.Inode, "data")
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len("original"))
			if _, err := restored.ReadAt(ctx, got, 0); err != nil || string(got) != "original" {
				t.Fatal(string(got), err)
			}
			if err := restored.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
