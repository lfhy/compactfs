package clusterbackup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSingleNamespaceAndFullBackupRetentionsAreIndependent(t *testing.T) {
	ctx := context.Background()
	f := newBackupFixture(t)
	f.store.Retention = 1
	full, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	selected, err := f.store.CreateNamespace(ctx, f.source, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.store.Load(ctx, full.Key); err != nil {
		t.Fatal("selected default backup pruned full cluster backup", err)
	}
	replacement, err := f.store.Create(ctx, f.source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.store.Load(ctx, selected.Key); err != nil {
		t.Fatal("full backup pruned selected default archive", err)
	}
	newest, err := f.store.CreateNamespace(ctx, f.source, "")
	if err != nil {
		t.Fatal(err)
	}
	infos, err := f.store.List(ctx)
	if err != nil || len(infos) != 2 {
		t.Fatalf("independent retention %+v %v", infos, err)
	}
	if _, err = f.store.Load(ctx, replacement.Key); err != nil {
		t.Fatal(err)
	}
	if _, err = f.store.Load(ctx, newest.Key); err != nil {
		t.Fatal(err)
	}
	// Data verification failure must not publish a restore or alter current DBs.
	current, err := f.source.Capture(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "failed")
	options := NamespaceRestoreOptions{Current: current, Authority: restoreOptions(f).Authority, VerifyObject: func(context.Context, ObjectRoot) error { return errors.New("object unavailable") }}
	if _, err = f.store.RestoreNamespace(ctx, newest.Key, destination, options); err == nil {
		t.Fatal("unverified objects published")
	}
	if _, err = os.Stat(destination); !os.IsNotExist(err) {
		t.Fatal("failed restore directory visible", err)
	}
}
