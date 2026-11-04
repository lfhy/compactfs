package meta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	pdb "github.com/cockroachdb/pebble/v2"
)

func TestPebbleBucketTransactionsAndSnapshots(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "metadata")
	e, err := OpenPebble(path, PebbleOptions{SyncPolicy: SyncAlways, CacheBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	bucket := []byte{'a', 0, 'b'}
	if err := e.Update(ctx, func(tx Tx) error {
		for _, name := range []string{"a", "ab", "abc", "b"} {
			if err := tx.Put(bucket, []byte(name), []byte(name)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("abort")
	if err := e.Update(ctx, func(tx Tx) error {
		if err := tx.Put(bucket, []byte("uncommitted"), []byte("data")); err != nil {
			return err
		}
		return failed
	}); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		if _, err := tx.Get(bucket, []byte("uncommitted")); !errors.Is(err, ErrNotFound) {
			t.Fatal("aborted write survived", err)
		}
		var names []string
		if err := tx.(RangeReadTx).Range(bucket, []byte("a"), []byte("ab"), func(k, v []byte) (bool, error) {
			names = append(names, string(k))
			return true, nil
		}); err != nil {
			return err
		}
		if len(names) != 1 || names[0] != "abc" {
			t.Fatal("range did not seek past cursor", names)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// An open snapshot must keep a consistent pair while a writer commits.
	if err := e.View(ctx, func(tx ReadTx) error {
		if err := e.Update(ctx, func(next Tx) error { return next.Delete(bucket, []byte("abc")) }); err != nil {
			return err
		}
		value, err := tx.Get(bucket, []byte("abc"))
		if err != nil || !bytes.Equal(value, []byte("abc")) {
			t.Fatal("snapshot changed under writer", string(value), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if EngineName(reopened) != EnginePebble {
		t.Fatal("auto did not detect directory engine")
	}
	if err := reopened.View(ctx, func(tx ReadTx) error {
		if _, err := tx.Get(bucket, []byte("abc")); !errors.Is(err, ErrNotFound) {
			t.Fatal("delete lost on reopen", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Options{Path: path, Engine: EngineBolt}); err == nil {
		t.Fatal("mismatched engine silently opened")
	}
}

func TestPebbleSerializesReadModifyWriteAndCancellation(t *testing.T) {
	e, err := OpenPebble(filepath.Join(t.TempDir(), "metadata"), PebbleOptions{SyncPolicy: SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	ctx := context.Background()
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Go(func() {
			for i := 0; i < 16; i++ {
				if err := e.Update(ctx, func(tx Tx) error {
					v, err := tx.Get([]byte("counter"), []byte("value"))
					if errors.Is(err, ErrNotFound) {
						v = []byte("0")
					} else if err != nil {
						return err
					}
					var n int
					_, err = fmt.Sscanf(string(v), "%d", &n)
					if err != nil {
						return err
					}
					return tx.Put([]byte("counter"), []byte("value"), fmt.Appendf(nil, "%d", n+1))
				}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := e.View(ctx, func(tx ReadTx) error {
		v, err := tx.Get([]byte("counter"), []byte("value"))
		if err != nil || string(v) != "512" {
			t.Fatal("lost concurrent update", string(v), err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	if err := e.Update(canceled, func(tx Tx) error {
		if err := tx.Put([]byte("counter"), []byte("canceled"), nil); err != nil {
			return err
		}
		cancel()
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled transaction committed", err)
	}
	if err := e.View(ctx, func(tx ReadTx) error {
		_, err := tx.Get([]byte("counter"), []byte("canceled"))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		return errors.New("canceled record exists")
	}); err != nil {
		t.Fatal(err)
	}
}

func TestPebbleRejectsForeignDatabase(t *testing.T) {
	t.Run("unrelated-directory", func(t *testing.T) {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, "user-data"), []byte("keep"), 0600); err != nil {
			t.Fatal(err)
		}
		if engine, err := Open(Options{Path: directory}); err == nil {
			_ = engine.Close()
			t.Fatal("initialized an unrelated nonempty directory")
		}
		entries, err := os.ReadDir(directory)
		if err != nil || len(entries) != 1 || entries[0].Name() != "user-data" {
			t.Fatal("directory modified", entries, err)
		}
	})
	path := filepath.Join(t.TempDir(), "foreign")
	db, err := pdb.Open(path, &pdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte("foreign"), []byte("keep"), pdb.Sync); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenPebble(path, PebbleOptions{}); err == nil {
		t.Fatal("foreign database accepted")
	}
}
