package array

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	mountcli "github.com/lfhy/compactfs/cmd/mount"
	setupcli "github.com/lfhy/compactfs/cmd/setup"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/utils"
)

func TestArrayLockInspectAndConditionalCleanup(t *testing.T) {
	ctx := context.Background()
	t.Setenv("HOME", t.TempDir())
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid1", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	mount := mountcli.New(conf.GatewayOptions{})
	if err := mount.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	profile, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := profile.Close(); err != nil {
		t.Fatal(err)
	}
	metadataBefore, err := os.ReadFile(mount.Profile.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	metadataInfo, err := os.Stat(mount.Profile.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	array, err := mount.Profile.Array.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	identity := array.StorageIdentity()
	if !strings.HasPrefix(identity, "array-v1:") || len(strings.TrimPrefix(identity, "array-v1:")) != 64 {
		t.Fatalf("array identity: %q", identity)
	}
	layout := strings.TrimPrefix(identity, "array-v1:")
	const key = "chunks/crash-leftover"
	keyHash := sha256.Sum256([]byte(key))
	lockKey := "cpfs-array/v1/parts/" + layout + "/locks/" + hex.EncodeToString(keyHash[:])
	leaf, err := backend.NewLocal(mount.Profile.Array.Members[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := leaf.AcquireOwner(ctx, lockKey)
	if err != nil {
		t.Fatal(err)
	}

	unlock, err := utils.LockState(mount.Profile.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("lock", "inspect", "-c", file, "--key", key); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err == nil {
		unlock()
		t.Fatal("lock inspection ignored the active metadata writer")
	}
	unlock()

	command = &Command{}
	if err := command.Init("lock", "inspect", "-c", file, "--key", key, "--json"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	metadataAfter, err := os.ReadFile(mount.Profile.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	metadataInfoAfter, err := os.Stat(mount.Profile.MetadataPath())
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(metadataBefore, metadataAfter) || !metadataInfo.ModTime().Equal(metadataInfoAfter.ModTime()) {
		t.Fatal("lock inspection changed metadata contents or mtime")
	}
	if _, err := leaf.InspectOwner(ctx, lockKey); err != nil {
		t.Fatalf("read-only inspection deleted the marker: %v", err)
	}
	observed, err := leaf.InspectOwner(ctx, lockKey)
	if err != nil {
		t.Fatal(err)
	}

	command = &Command{}
	if err := command.Init("lock", "remove", "-c", file, "--key", key, "--fingerprint", strings.Repeat("0", 64), "--yes"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); !errors.Is(err, backend.ErrOwnerChanged) {
		t.Fatalf("stale lock cleanup: %v", err)
	}
	if _, err := leaf.InspectOwner(ctx, lockKey); err != nil {
		t.Fatalf("stale lock cleanup deleted the marker: %v", err)
	}

	command = &Command{}
	if err := command.Init("lock", "remove", "-c", file, "--key", key, "--fingerprint", observed.Fingerprint(), "--yes", "--json"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.InspectOwner(ctx, lockKey); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cleaned lock remains: %v", err)
	}
	if err := leaf.ReleaseOwner(ctx, lockKey, lease); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("cleaned acquisition remained releasable: %v", err)
	}

	probe := &Command{}
	if err := probe.Init("lock", "probe", "-c", file, "--yes"); err != nil {
		t.Fatal(err)
	}
	if err := probe.Run(); !errors.Is(err, backend.ErrNotSupported) {
		t.Fatalf("probe without a conditional backend: %v", err)
	}
}

func TestArrayLockCommandRequiresExplicitOfflineConfirmation(t *testing.T) {
	file := filepath.Join(t.TempDir(), "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid1", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"lock", "inspect", "-c", file},
		{"lock", "remove", "-c", file, "--key", "chunks/x", "--fingerprint", strings.Repeat("0", 64)},
		{"lock", "remove", "-c", file, "--key", "chunks/x", "--fingerprint", "ABC", "--yes"},
		{"lock", "probe", "-c", file},
		{"lock", "probe", "-c", file, "--yes", "--key", "chunks/x"},
		{"lock", "probe", "-c", file, "--yes", "--fingerprint", strings.Repeat("0", 64)},
		{"repair", "-c", file, "--all", "--yes"},
	} {
		command := &Command{}
		if err := command.Init(args...); err == nil {
			t.Fatalf("unsafe arguments accepted: %v", args)
		}
	}
}

func TestArrayLockMaintenanceRequiresExistingMetadata(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "array.toml")
	setup := setupcli.New()
	if err := setup.Init("-c", file, "--yes", "--config-only", "--level", "raid1", "--codec", "none", "--cache", "none"); err != nil {
		t.Fatal(err)
	}
	if err := setup.Run(); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("lock", "inspect", "-c", file, "--key", "chunks/x"); err != nil {
		t.Fatal(err)
	}
	if err := command.Run(); err == nil || !strings.Contains(err.Error(), "metadata is missing") {
		t.Fatalf("missing metadata accepted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "volumes", "array", "members", "member-01")); !os.IsNotExist(err) {
		t.Fatalf("read-only maintenance initialized a member directory: %v", err)
	}
}
