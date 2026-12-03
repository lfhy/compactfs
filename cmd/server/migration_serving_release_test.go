package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationServingReleaseCLIRequiresFixedPrepareInputs(t *testing.T) {
	root := t.TempDir()
	base := []string{"migration-serving-release", "prepare", "--config=", "--plan-file", filepath.Join(root, "plan.json"), "--destination-dirs", filepath.Join(root, "roots.json"), "--service", "meta", "--completion-directory", filepath.Join(root, "member"), "--proof-file", filepath.Join(root, "proof.bin"), "--authorized-at", "2026-12-04T00:00:00Z"}
	var command Command
	if err := command.Init(base...); err != nil {
		t.Fatal(err)
	}
	if command.migrationServingRelease == nil {
		t.Fatal("release CLI not registered")
	}
	for _, change := range []struct{ name, flag, value string }{
		{"missing timestamp", "--authorized-at", ""},
		{"noncanonical timestamp", "--authorized-at", "2026-12-04T01:00:00+01:00"},
		{"wrong service", "--service", "data"},
		{"missing proof", "--proof-file", ""},
		{"missing completion", "--completion-directory", ""},
		{"missing plan", "--plan-file", ""},
		{"missing members", "--destination-dirs", ""},
	} {
		t.Run(change.name, func(t *testing.T) {
			args := append([]string(nil), base...)
			for i, s := range args {
				if s == change.flag {
					args[i+1] = change.value
				}
			}
			if err := new(Command).Init(args...); err == nil {
				t.Fatal("ambiguous prepare inputs accepted")
			}
		})
	}
	resume := []string{"migration-serving-release", "resume", "--config=", "--plan-file", filepath.Join(root, "plan.json"), "--destination-dirs", filepath.Join(root, "roots.json")}
	if err := new(Command).Init(resume...); err != nil {
		t.Fatal(err)
	}
	for _, extra := range [][]string{{"--proof-file", filepath.Join(root, "new-proof.bin")}, {"--authorized-at", "2026-12-05T00:00:00Z"}, {"--completion-directory", filepath.Join(root, "other-leader")}, {"--service", "auth"}, {"--timeout", "0s"}, {"extra"}} {
		if err := new(Command).Init(append(append([]string(nil), resume...), extra...)...); err == nil {
			t.Fatalf("resume accepted new evidence/invalid args: %v", extra)
		}
	}
}

func TestMigrationServingReleaseCLIReadsTOMLAndRejectsUnsafeLocalInputs(t *testing.T) {
	root := t.TempDir()
	rootsPath := filepath.Join(root, "roots.json")
	members, err := json.Marshal(map[string]string{"member": filepath.Join(root, "member")})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rootsPath, members, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(root, "config.toml")
	text := "[cluster.migration_serving_release]\nplan_file = " + quoteServingReleasePath(filepath.Join(root, "plan.json")) + "\ndestination_dirs = " + quoteServingReleasePath(rootsPath) + "\nservice = \"auth\"\ncompletion_directory = " + quoteServingReleasePath(filepath.Join(root, "member")) + "\nproof_file = " + quoteServingReleasePath(filepath.Join(root, "proof.bin")) + "\nauthorized_at = \"2026-12-04T00:00:00Z\"\ntimeout = \"3s\"\n"
	if err := os.WriteFile(cfg, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	var command Command
	if err := command.Init("migration-serving-release", "prepare", "--config", cfg); err != nil {
		t.Fatal(err)
	}
	c := command.migrationServingRelease
	if c.service != "auth" || c.planFile != filepath.Join(root, "plan.json") {
		t.Fatal("TOML binding lost")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var output bytes.Buffer
	if err := c.run(ctx, &output); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if output.Len() != 0 {
		t.Fatal("canceled operation emitted evidence")
	}
	if err := os.WriteFile(filepath.Join(root, "real-proof.bin"), []byte("operator fixture; not a verified transition"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "real-proof.bin"), c.proofFile); err != nil {
		t.Fatal(err)
	}
	if err := c.run(context.Background(), &output); err == nil {
		t.Fatal("symlink proof accepted")
	}
	if _, err := os.Lstat(c.planFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("bad proof created a plan", err)
	}
	if output.Len() != 0 {
		t.Fatal("rejected proof emitted output")
	}
	// A sparse over-limit proof must fail at the bounded file reader before the
	// Authority roots are opened or any durable intent is created.
	large := filepath.Join(root, "large-proof.bin")
	f, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate((32 << 20) + 1); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	c.proofFile = large
	if err := c.run(context.Background(), &output); err == nil || !strings.Contains(err.Error(), "bounded") {
		t.Fatal("oversize proof did not fail at input bound", err)
	}
	if _, err := os.Lstat(c.planFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func quoteServingReleasePath(s string) string { raw, _ := json.Marshal(s); return string(raw) }
