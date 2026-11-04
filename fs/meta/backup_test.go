package meta

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	fsformat "github.com/lfhy/compactfs/fs/format"
)

func backupFixture(t *testing.T) (*BoltEngine, *Namespace, string) {
	t.Helper()
	name := filepath.Join(t.TempDir(), "metadata.db")
	e, err := OpenBolt(name, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	ns, err := OpenNamespace(context.Background(), e)
	if err != nil {
		t.Fatal(err)
	}
	format, err := fsformat.New(4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureFormat(context.Background(), e, format); err != nil {
		t.Fatal(err)
	}
	return e, ns, name
}

func TestBackupRetentionRestoreAndValidation(t *testing.T) {
	ctx := context.Background()
	e, ns, _ := backupFixture(t)
	objects := backend.NewMemory()
	store := BackupStore{Backend: objects, VolumeID: ns.VolumeID(), Retention: 2}
	entry, err := ns.Create(ctx, 1, "kept", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := store.Create(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	backups, err := store.List(ctx)
	if err != nil || len(backups) != 2 {
		t.Fatalf("backups=%v err=%v", backups, err)
	}
	destination := filepath.Join(t.TempDir(), "restored.db")
	if _, err := RestoreBoltBackup(ctx, objects, backups[0], destination); err != nil {
		t.Fatal(err)
	}
	restored, err := OpenBolt(destination, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	next, err := OpenNamespace(ctx, restored)
	if err != nil {
		t.Fatal(err)
	}
	got, err := next.Lookup(1, "kept")
	if err != nil || got.Inode != entry.Inode || next.VolumeID() != ns.VolumeID() {
		t.Fatalf("restore: %+v %v", got, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	if err := objects.Put(ctx, backups[0].Key, bytes.NewReader([]byte("corrupt")), 7); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBoltBackup(ctx, objects, backups[0], destination); err == nil {
		t.Fatal("corrupt snapshot accepted")
	}
	after, _ := os.ReadFile(destination)
	if !bytes.Equal(before, after) {
		t.Fatal("failed restore changed destination")
	}
}

func TestBackupRejectsLocalOnlyReferences(t *testing.T) {
	ctx := context.Background()
	e, ns, _ := backupFixture(t)
	entry, err := ns.Create(ctx, 1, "dirty", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	entry.Size = 4
	entry.Chunks = []chunk.Ref{{Hash: chunk.Hash([]byte("data")), RawSize: 4, StoredSize: 4, Codec: chunk.StagedCodec}}
	if err := ns.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	objects := backend.NewMemory()
	store := BackupStore{Backend: objects, VolumeID: ns.VolumeID()}
	if _, err := store.Create(ctx, e); err == nil {
		t.Fatal("local-only recovery point was published")
	}
	items, err := store.List(ctx)
	if err != nil || len(items) != 0 {
		t.Fatalf("partial backup published: %v %v", items, err)
	}
}

func TestCompactRetainsLiveKeysAndRollback(t *testing.T) {
	ctx := context.Background()
	e, ns, name := backupFixture(t)
	if _, err := ns.Create(ctx, 1, "live", KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("x"), 4<<20)
	if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("scratch"), []byte("large"), data) }); err != nil {
		t.Fatal(err)
	}
	if err := e.Update(ctx, func(tx Tx) error { return tx.Delete([]byte("scratch"), []byte("large")) }); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	before, _ := os.Stat(name)
	previous, err := CompactBoltFile(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(name)
	if after.Size() >= before.Size() {
		t.Fatalf("compact did not shrink: %d >= %d", after.Size(), before.Size())
	}
	if _, err := InspectBoltFile(ctx, previous); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBoltFile(ctx, name); err != nil {
		t.Fatal(err)
	}
}

func TestAutomaticBackupAndFinalSnapshot(t *testing.T) {
	e, ns, _ := backupFixture(t)
	objects := backend.NewMemory()
	service, err := StartBackup(BackupStore{Backend: objects, VolumeID: ns.VolumeID(), Retention: 3}, e, BackupOptions{Interval: 5 * time.Millisecond, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	deadline := time.Now().Add(2 * time.Second)
	for service.Stats().Completed < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if service.Stats().Completed < 2 {
		t.Fatalf("periodic backup did not run: %+v", service.Stats())
	}
	service.Stop()
	if _, err := ns.Create(context.Background(), 1, "final", KindFile, 0o600, 0, 0); err != nil {
		t.Fatal(err)
	}
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	if service.Stats().Completed < 3 {
		t.Fatal("final snapshot missing")
	}
}
