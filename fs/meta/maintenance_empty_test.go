package meta

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestInspectBoltFileEmptyDistinguishesUnformattedEmptyState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "namespace.db")
	engine, err := OpenBolt(path, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	empty, err := InspectBoltFileEmpty(ctx, path)
	if err != nil {
		t.Fatalf("inspect freshly opened bolt file: %v", err)
	}
	if !empty {
		t.Fatal("freshly opened zero-bucket bolt file was not classified as empty")
	}
	// A legacy image is only installable when it carries no buckets at all.
	engine, err = OpenBolt(path, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte("legacy-data"), []byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	empty, err = InspectBoltFileEmpty(ctx, path)
	if err != nil {
		t.Fatalf("inspect populated bolt file: %v", err)
	}
	if empty {
		t.Fatal("populated bolt file was classified as empty")
	}
}

func TestInspectBoltFileEmptyRejectsNonBoltAndTruncatedImages(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	foreign := filepath.Join(dir, "foreign.db")
	if err := os.WriteFile(foreign, []byte("not a bbolt image"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBoltFileEmpty(ctx, foreign); err == nil {
		t.Fatal("non-bbolt image was accepted")
	}
	path := filepath.Join(dir, "truncated.db")
	engine, err := OpenBolt(path, BoltOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, info.Size()-1); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBoltFileEmpty(ctx, path); err == nil {
		t.Fatal("truncated bbolt image was accepted")
	}
}
