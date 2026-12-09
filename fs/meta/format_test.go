package meta

import (
	"context"
	"errors"
	"testing"

	fsformat "github.com/lfhy/compactfs/fs/format"
)

func TestEnsureFormatPersistsAndRejectsGeometryChanges(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	want, err := fsformat.New(64 << 10)
	if err != nil {
		t.Fatal(err)
	}
	got, err := EnsureFormat(ctx, engine, want)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(want) {
		t.Fatalf("created format = %+v, want %+v", got, want)
	}
	stored, found, err := ReadFormat(ctx, engine)
	if err != nil || !found || !stored.Equal(want) {
		t.Fatalf("read format = %+v, %t, %v", stored, found, err)
	}
	if _, err := EnsureFormat(ctx, engine, want); err != nil {
		t.Fatalf("reopen: %v", err)
	}
	other, err := fsformat.New(128 << 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureFormat(ctx, engine, other); err == nil {
		t.Fatal("volume reopened with a different chunk size")
	}
}

func TestEnsureFormatRefusesChunksWithoutVolumeMarker(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte(chunksBucket), chunkKey(2, 0), []byte("legacy ref"))
	}); err != nil {
		t.Fatal(err)
	}
	want, err := fsformat.New(4096)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := EnsureFormat(ctx, engine, want); !errors.Is(err, ErrLegacyVolume) {
		t.Fatalf("legacy volume error = %v", err)
	}
	if _, found, err := ReadFormat(ctx, engine); err != nil || found {
		t.Fatalf("legacy volume gained a format: %t, %v", found, err)
	}
}

func TestReadFormatRejectsCorruptRecord(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte(formatBucket), []byte(formatKey), []byte("not a format"))
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ReadFormat(ctx, engine); !errors.Is(err, fsformat.ErrInvalidFormat) {
		t.Fatalf("corrupt record error = %v", err)
	}
}

func TestEnsureBackendIdentity(t *testing.T) {
	ctx := context.Background()
	for _, identity := range []string{"", "array-v1:layout-a"} {
		engine := NewMemoryEngine()
		if err := EnsureBackendIdentity(ctx, engine, identity); err != nil {
			t.Fatal(err)
		}
		if err := EnsureBackendIdentity(ctx, engine, identity); err != nil {
			t.Fatal(err)
		}
		if err := EnsureBackendIdentity(ctx, engine, "array-v1:layout-b"); err == nil {
			t.Fatal("changed backend identity accepted")
		}
	}
	engine := NewMemoryEngine()
	if err := engine.Update(ctx, func(tx Tx) error { return tx.Put([]byte(chunksBucket), chunkKey(2, 0), []byte("reference")) }); err != nil {
		t.Fatal(err)
	}
	if err := EnsureBackendIdentity(ctx, engine, "array-v1:layout"); err == nil {
		t.Fatal("silently switched existing objects to an empty array")
	}
}

func TestRebaseBackendIdentityRequiresExactSource(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	if err := EnsureBackendIdentity(ctx, engine, "clusterstore/v1:/source/placement.db"); err != nil {
		t.Fatal(err)
	}
	if err := RebaseBackendIdentity(ctx, engine, "clusterstore/v1:/other/placement.db", "clusterstore/v1:/target/placement.db"); err == nil {
		t.Fatal("rebase accepted a drifted source identity")
	}
	if identity, found, err := ReadBackendIdentity(ctx, engine); err != nil || !found || identity != "clusterstore/v1:/source/placement.db" {
		t.Fatalf("failed rebase changed identity: %q %t %v", identity, found, err)
	}
	if err := RebaseBackendIdentity(ctx, engine, "clusterstore/v1:/source/placement.db", "clusterstore/v1:/target/placement.db"); err != nil {
		t.Fatal(err)
	}
	if identity, found, err := ReadBackendIdentity(ctx, engine); err != nil || !found || identity != "clusterstore/v1:/target/placement.db" {
		t.Fatalf("rebased identity = %q %t %v", identity, found, err)
	}
	if err := RebaseBackendIdentity(ctx, engine, "", "clusterstore/v1:/target/placement.db"); err == nil {
		t.Fatal("rebase accepted an empty source over an existing binding")
	}
	legacy := NewMemoryEngine()
	if err := RebaseBackendIdentity(ctx, legacy, "", "clusterstore/v1:/target/placement.db"); err != nil {
		t.Fatalf("rebase of unbound legacy image: %v", err)
	}
	if identity, found, err := ReadBackendIdentity(ctx, legacy); err != nil || !found || identity != "clusterstore/v1:/target/placement.db" {
		t.Fatalf("legacy rebased identity = %q %t %v", identity, found, err)
	}
}

func TestReadBackendIdentityDoesNotCreateBinding(t *testing.T) {
	ctx := context.Background()
	engine := NewMemoryEngine()
	identity, found, err := ReadBackendIdentity(ctx, engine)
	if err != nil || found || identity != "" {
		t.Fatalf("unbound identity = %q, %t, %v", identity, found, err)
	}
	if err := EnsureBackendIdentity(ctx, engine, "array-v1:layout"); err != nil {
		t.Fatal(err)
	}
	identity, found, err = ReadBackendIdentity(ctx, engine)
	if err != nil || !found || identity != "array-v1:layout" {
		t.Fatalf("bound identity = %q, %t, %v", identity, found, err)
	}
}
