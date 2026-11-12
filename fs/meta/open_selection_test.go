package meta

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestNativeEngineSelectionAndForeignDirectory(t *testing.T) {
	ctx := context.Background()
	for _, existingEmpty := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "metadata")
		if existingEmpty {
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
		}
		e, err := Open(Options{Path: path, Engine: " NATIVE "})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Update(ctx, func(tx Tx) error { return tx.Put([]byte("extension"), []byte("key"), []byte("value")) }); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		for _, wrong := range []string{EngineBolt, EnginePebble} {
			if e, err := Open(Options{Path: path, Engine: wrong}); err == nil {
				_ = e.Close()
				t.Fatalf("accepted %s for native directory", wrong)
			}
		}
		e, err = Open(Options{Path: path + string(os.PathSeparator)})
		if err != nil {
			t.Fatal(err)
		}
		if EngineName(e) != EngineNative {
			t.Fatal("auto lost native engine identity")
		}
		if err := e.View(ctx, func(tx ReadTx) error {
			v, err := tx.Get([]byte("extension"), []byte("key"))
			if err == nil && string(v) != "value" {
				t.Fatal("lost extension value")
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
	}
	foreign := t.TempDir()
	file := filepath.Join(foreign, "unrelated")
	if err := os.WriteFile(file, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if e, err := Open(Options{Path: foreign, Engine: EngineNative}); err == nil {
		_ = e.Close()
		t.Fatal("opened unrelated nonempty directory")
	}
	entries, err := os.ReadDir(foreign)
	if err != nil || len(entries) != 1 {
		t.Fatalf("changed foreign directory: %v %v", entries, err)
	}
	value, err := os.ReadFile(file)
	if err != nil || string(value) != "keep" {
		t.Fatal("changed foreign data", err)
	}
	defaultPath := filepath.Join(t.TempDir(), "default")
	kind, err := (Options{Path: defaultPath}).Kind()
	if err != nil || kind != EngineBolt {
		t.Fatal("changed new-path default", kind, err)
	}
}
