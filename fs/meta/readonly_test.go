package meta

import (
	"context"
	"crypto/sha256"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

type metadataTreeEntry struct {
	Mode    fs.FileMode
	Size    int64
	ModTime time.Time
	Digest  [32]byte
}

func snapshotMetadataTree(t *testing.T, root string) map[string]metadataTreeEntry {
	t.Helper()
	snapshot := make(map[string]metadataTreeEntry)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		item := metadataTreeEntry{Mode: info.Mode(), Size: info.Size(), ModTime: info.ModTime()}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			item.Digest = sha256.Sum256(data)
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		snapshot[relative] = item
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func assertMetadataTreeUnchanged(t *testing.T, before, after map[string]metadataTreeEntry) {
	t.Helper()
	if reflect.DeepEqual(before, after) {
		return
	}
	for path, old := range before {
		if current, ok := after[path]; !ok {
			t.Errorf("read-only open removed %s", path)
		} else if !reflect.DeepEqual(old, current) {
			t.Errorf("read-only open changed %s: before=%+v after=%+v", path, old, current)
		}
	}
	for path := range after {
		if _, ok := before[path]; !ok {
			t.Errorf("read-only open created %s", path)
		}
	}
	t.Fatal("read-only metadata open changed the filesystem tree")
}

func TestOpenReadOnlyNeverInitializesMissingMetadata(t *testing.T) {
	for _, engine := range []string{EngineBolt, EnginePebble, EngineNative, EngineAuto} {
		t.Run(engine, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "not-created", "metadata")
			if _, err := OpenReadOnly(Options{Path: path, Engine: engine}); err == nil {
				t.Fatal("missing metadata opened successfully")
			}
			if _, err := os.Lstat(filepath.Join(root, "not-created")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("read-only open created a directory: %v", err)
			}
		})
	}
}

func TestOpenReadOnlyPreservesEveryProductionEngine(t *testing.T) {
	cases := []struct {
		name   string
		engine string
		path   func(string) string
	}{
		{name: "bbolt", engine: EngineBolt, path: func(root string) string { return filepath.Join(root, "metadata.db") }},
		{name: "pebble", engine: EnginePebble, path: func(root string) string { return filepath.Join(root, "metadata-pebble") }},
		{name: "native", engine: EngineNative, path: func(root string) string { return filepath.Join(root, "metadata-native") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			options := Options{Path: tc.path(t.TempDir()), Engine: tc.engine}
			engine, err := Open(options)
			if err != nil {
				t.Fatal(err)
			}
			if err := engine.Update(ctx, func(tx Tx) error {
				return tx.Put([]byte("readonly-test"), []byte("key"), []byte("value"))
			}); err != nil {
				t.Fatal(err)
			}
			if syncer, ok := engine.(Syncer); ok {
				if err := syncer.Sync(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := engine.Close(); err != nil {
				t.Fatal(err)
			}

			root := options.Path
			if tc.engine == EngineBolt {
				root = filepath.Dir(options.Path)
			}
			before := snapshotMetadataTree(t, root)
			readOnly, err := OpenReadOnly(options)
			if err != nil {
				t.Fatal(err)
			}
			if got := EngineName(readOnly); got != tc.engine {
				t.Fatalf("read-only engine = %s, want %s", got, tc.engine)
			}
			var got string
			if err := readOnly.View(ctx, func(view ReadTx) error {
				value, err := view.Get([]byte("readonly-test"), []byte("key"))
				got = string(value)
				return err
			}); err != nil {
				t.Fatal(err)
			}
			if got != "value" {
				t.Fatalf("read-only value = %q", got)
			}
			if err := readOnly.Update(ctx, func(Tx) error {
				return errors.New("must not run")
			}); !errors.Is(err, ErrReadOnly) {
				t.Fatalf("read-only update = %v", err)
			}
			if err := readOnly.Close(); err != nil {
				t.Fatal(err)
			}
			assertMetadataTreeUnchanged(t, before, snapshotMetadataTree(t, root))
		})
	}
}

func TestOpenReadOnlyNativeDoesNotRepairTruncatedTail(t *testing.T) {
	ctx := context.Background()
	directory := filepath.Join(t.TempDir(), "native")
	options := Options{Path: directory, Engine: EngineNative}
	engine, err := Open(options)
	if err != nil {
		t.Fatal(err)
	}
	if err := engine.Update(ctx, func(tx Tx) error {
		return tx.Put([]byte("readonly-test"), []byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(directory, nativeFileName)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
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
	before := snapshotMetadataTree(t, directory)
	if _, err := OpenReadOnly(options); err == nil {
		t.Fatal("truncated native tail was accepted by read-only open")
	} else if !strings.Contains(err.Error(), "incomplete native transaction") {
		t.Fatalf("unexpected read-only error: %v", err)
	}
	assertMetadataTreeUnchanged(t, before, snapshotMetadataTree(t, directory))
	if info, err := os.Stat(path); err != nil || info.Size() != before[nativeFileName].Size {
		t.Fatalf("read-only open changed native size: %+v %v", info, err)
	}
}

func TestOpenReadOnlyRejectsForeignDirectoryWithoutMutation(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "foreign")
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
	foreign := filepath.Join(path, "foreign.txt")
	if err := os.WriteFile(foreign, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := snapshotMetadataTree(t, path)
	if _, err := OpenReadOnly(Options{Path: path, Engine: EnginePebble}); err == nil {
		t.Fatal("foreign directory opened as Pebble")
	}
	assertMetadataTreeUnchanged(t, before, snapshotMetadataTree(t, path))
	if data, err := os.ReadFile(foreign); err != nil || string(data) != "keep" {
		t.Fatalf("foreign file changed: %q %v", data, err)
	}
}
