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
	"github.com/lfhy/compactfs/fs/meta"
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

type lockCLIFixture struct {
	file     string
	profile  *storage.Profile
	leaf     *backend.Local
	key      string
	lockKey  string
	identity string
	metadata []string
}

func newLockCLIFixture(t *testing.T, metadataArgs ...string) *lockCLIFixture {
	t.Helper()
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
	mountArgs := append([]string{"-c", file}, metadataArgs...)
	if err := mount.Init(mountArgs...); err != nil {
		t.Fatal(err)
	}
	runtime, err := storage.Open(mount.Profile)
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	array, err := mount.Profile.Array.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	identity := array.StorageIdentity()
	const key = "chunks/crash-leftover"
	keyHash := sha256.Sum256([]byte(key))
	lockKey := "cpfs-array/v1/parts/" + strings.TrimPrefix(identity, "array-v1:") + "/locks/" + hex.EncodeToString(keyHash[:])
	leaf, err := backend.NewLocal(mount.Profile.Array.Members[0].Path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := leaf.AcquireOwner(ctx, lockKey); err != nil {
		t.Fatal(err)
	}
	return &lockCLIFixture{file: file, profile: mount.Profile, leaf: leaf, key: key, lockKey: lockKey, identity: identity, metadata: append([]string(nil), metadataArgs...)}
}

func (f *lockCLIFixture) mutateMetadata(t *testing.T, mutate func(meta.Tx) error) {
	t.Helper()
	options, err := f.profile.MetadataOptions()
	if err != nil {
		t.Fatal(err)
	}
	engine, err := meta.Open(options)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := engine.Update(ctx, mutate); err != nil {
		_ = engine.Close()
		t.Fatal(err)
	}
	if syncer, ok := engine.(meta.Syncer); ok {
		if err := syncer.Sync(ctx); err != nil {
			_ = engine.Close()
			t.Fatal(err)
		}
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
}

func (f *lockCLIFixture) args(prefix ...string) []string {
	args := append([]string(nil), prefix...)
	args = append(args, "-c", f.file)
	return append(args, f.metadata...)
}

func (f *lockCLIFixture) assertMarkerRetained(t *testing.T, fingerprint string) {
	t.Helper()
	marker, err := f.leaf.InspectOwner(context.Background(), f.lockKey)
	if err != nil {
		t.Fatalf("rejected maintenance changed the owner marker: %v", err)
	}
	if marker.Fingerprint() != fingerprint {
		t.Fatalf("rejected maintenance replaced the owner marker: got=%s want=%s", marker.Fingerprint(), fingerprint)
	}
}

func TestArrayLockMaintenanceRejectsInvalidVolumeIdentity(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(meta.Tx) error
		want   string
	}{
		{
			name: "missing volume format",
			mutate: func(tx meta.Tx) error {
				return tx.Delete([]byte("format"), []byte("volume"))
			},
			want: "no initialized volume format",
		},
		{
			name: "missing array identity",
			mutate: func(tx meta.Tx) error {
				return tx.Delete([]byte("format"), []byte("backend_identity"))
			},
			want: "no matching array identity",
		},
		{
			name: "mismatched array identity",
			mutate: func(tx meta.Tx) error {
				return tx.Put([]byte("format"), []byte("backend_identity"), []byte("array-v1:"+strings.Repeat("0", 64)))
			},
			want: "no matching array identity",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newLockCLIFixture(t)
			fixture.mutateMetadata(t, tc.mutate)
			observed, err := fixture.leaf.InspectOwner(context.Background(), fixture.lockKey)
			if err != nil {
				t.Fatal(err)
			}
			for _, command := range []struct {
				name string
				args []string
			}{
				{name: "inspect", args: fixture.args("lock", "inspect", "--key", fixture.key)},
				{name: "remove", args: fixture.args("lock", "remove", "--key", fixture.key, "--fingerprint", observed.Fingerprint(), "--yes")},
			} {
				cmd := &Command{}
				if err := cmd.Init(command.args...); err != nil {
					t.Fatalf("%s args: %v", command.name, err)
				}
				if err := cmd.Run(); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("%s accepted invalid identity: %v (want %q)", command.name, err, tc.want)
				}
				fixture.assertMarkerRetained(t, observed.Fingerprint())
			}
		})
	}
}

func TestArrayLockCLIReadOnlyPreservesNativeCrashTail(t *testing.T) {
	nativeDirectory := filepath.Join(t.TempDir(), "native-metadata")
	fixture := newLockCLIFixture(t, "--metadata", nativeDirectory, "--metadata-engine", "native")
	walPath := filepath.Join(nativeDirectory, "native.wal")
	file, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{1, 2, 3}); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	observed, err := fixture.leaf.InspectOwner(context.Background(), fixture.lockKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		fixture.args("lock", "inspect", "--key", fixture.key),
		fixture.args("lock", "remove", "--key", fixture.key, "--fingerprint", observed.Fingerprint(), "--yes"),
	} {
		command := &Command{}
		if err := command.Init(args...); err != nil {
			t.Fatal(err)
		}
		if err := command.Run(); err == nil || !strings.Contains(err.Error(), "incomplete native transaction") {
			t.Fatalf("native crash tail was accepted or misreported: %v", err)
		}
		after, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		afterInfo, err := os.Stat(walPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(after, before) || afterInfo.Size() != info.Size() || !afterInfo.ModTime().Equal(info.ModTime()) {
			t.Fatalf("CLI repaired the native crash tail: before=%d/%v after=%d/%v", info.Size(), info.ModTime(), afterInfo.Size(), afterInfo.ModTime())
		}
		fixture.assertMarkerRetained(t, observed.Fingerprint())
	}
}
