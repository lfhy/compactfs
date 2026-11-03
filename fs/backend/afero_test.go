package backend

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/spf13/afero"
)

func TestAferoObjectsAndReaderOwnership(t *testing.T) {
	for _, name := range []string{"memory", "disk"} {
		t.Run(name, func(t *testing.T) {
			var fs afero.Fs = afero.NewMemMapFs()
			root := "/objects"
			if name == "disk" {
				fs, root = afero.NewOsFs(), filepath.Join(t.TempDir(), "objects")
			}
			b, err := NewAfero(fs, root)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			data := []byte("original")
			if err := b.Put(ctx, "chunks/aa", bytes.NewReader(data), int64(len(data))); err != nil {
				t.Fatal(err)
			}
			data[0] = 'X'
			r, err := b.Get(ctx, "chunks/aa")
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if err := b.Put(ctx, "chunks/aa", strings.NewReader("replacement"), -1); err != nil {
				t.Fatal(err)
			}
			old, err := io.ReadAll(r)
			if err != nil || string(old) != "original" {
				t.Fatalf("existing reader lost its object: %q %v", old, err)
			}
			for _, key := range []string{"chunks/ab", "chunks/b", "other"} {
				if err := b.Put(ctx, key, strings.NewReader("x"), 1); err != nil {
					t.Fatal(err)
				}
			}
			if err := afero.WriteFile(fs, filepath.Join(root, "chunks", aferoTempPrefix+"leftover"), []byte("partial"), 0o600); err != nil {
				t.Fatal(err)
			}
			objects, err := b.List(ctx, "chunks/a")
			var keys []string
			for _, object := range objects {
				keys = append(keys, object.Key)
			}
			if err != nil || !reflect.DeepEqual(keys, []string{"chunks/aa", "chunks/ab"}) {
				t.Fatalf("lexical prefix listing: %+v %v", objects, err)
			}
			info, err := b.Stat(ctx, "chunks/aa")
			if err != nil || info.Size != 11 || info.ModTime.IsZero() {
				t.Fatalf("object attributes: %+v %v", info, err)
			}
			if err := b.Delete(ctx, "chunks/aa"); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Get(ctx, "chunks/aa"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("deleted object: %v", err)
			}
			if err := b.Delete(ctx, "missing"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("missing delete: %v", err)
			}
			if _, err := b.Stat(ctx, "chunks"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("directory treated as object: %v", err)
			}
		})
	}
}

func TestAferoImmutableConcurrentPublication(t *testing.T) {
	b, err := NewAfero(afero.NewMemMapFs(), "/objects")
	if err != nil {
		t.Fatal(err)
	}
	const writers = 16
	results := make(chan error, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			results <- b.PutImmutable(context.Background(), "same", bytes.NewReader(bytes.Repeat([]byte{byte(i)}, 4096)), 4096)
		})
	}
	wg.Wait()
	close(results)
	success := 0
	for err := range results {
		if err == nil {
			success++
		} else if !errors.Is(err, ErrExists) {
			t.Fatal(err)
		}
	}
	if success != 1 {
		t.Fatalf("successful publications = %d", success)
	}
	r, err := b.Get(context.Background(), "same")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil || len(data) != 4096 || !bytes.Equal(data, bytes.Repeat(data[:1], 4096)) {
		t.Fatalf("partial or mixed object: size=%d err=%v", len(data), err)
	}
}

type faultAferoFS struct {
	afero.Fs
	stage     string
	err       error
	published bool
}

func (f *faultAferoFS) Open(name string) (afero.File, error) {
	file, err := f.Fs.Open(name)
	if err == nil && (f.stage == "directory-sync" || f.stage == "publish-sync" && f.published) {
		return &faultAferoFile{File: file, stage: "sync", err: f.err}, nil
	}
	return file, err
}

func (f *faultAferoFS) OpenFile(name string, flags int, mode os.FileMode) (afero.File, error) {
	file, err := f.Fs.OpenFile(name, flags, mode)
	if err == nil && strings.HasPrefix(filepath.Base(name), aferoTempPrefix) {
		return &faultAferoFile{File: file, stage: f.stage, err: f.err}, nil
	}
	return file, err
}

func (f *faultAferoFS) Rename(old, new string) error {
	if f.stage == "rename" {
		return f.err
	}
	err := f.Fs.Rename(old, new)
	if err == nil {
		f.published = true
	}
	return err
}

type faultAferoFile struct {
	afero.File
	stage string
	err   error
}

func (f *faultAferoFile) Write(p []byte) (int, error) {
	if f.stage == "write" {
		return 0, f.err
	}
	return f.File.Write(p)
}

func (f *faultAferoFile) Sync() error {
	if f.stage == "sync" {
		return f.err
	}
	return f.File.Sync()
}

func (f *faultAferoFile) Close() error {
	err := f.File.Close()
	if f.stage == "close" {
		return f.err
	}
	return err
}

func TestAferoFailedWritePreservesObjectAndCleansTemporaryFiles(t *testing.T) {
	for _, stage := range []string{"write", "sync", "close", "rename", "directory-sync", "size", "cancel"} {
		t.Run(stage, func(t *testing.T) {
			fs := &faultAferoFS{Fs: afero.NewMemMapFs(), err: errors.New("injected failure")}
			b, err := NewAfero(fs, "/objects")
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Put(context.Background(), "key", strings.NewReader("old"), 3); err != nil {
				t.Fatal(err)
			}
			fs.stage = stage
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			size := int64(3)
			if stage == "size" {
				size = 10
			}
			if stage == "cancel" {
				cancel()
			}
			if err := b.Put(ctx, "key", strings.NewReader("new"), size); err == nil {
				t.Fatal("failed write reported success")
			} else if stage != "size" && stage != "cancel" && !errors.Is(err, fs.err) {
				t.Fatal(err)
			}
			fs.stage = ""
			got, err := afero.ReadFile(fs, "/objects/key")
			if err != nil || string(got) != "old" {
				t.Fatalf("failed write changed object: %q %v", got, err)
			}
			files, err := afero.ReadDir(fs, "/objects")
			if err != nil || len(files) != 1 || files[0].Name() != "key" {
				t.Fatalf("temporary file leaked: %+v %v", files, err)
			}
		})
	}
}

func TestAferoRejectsEscapingKeysAndCancelledReads(t *testing.T) {
	b, err := NewAfero(afero.NewMemMapFs(), "/objects")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, key := range []string{"", "/absolute", "../outside", "a/../../outside", "a\\..\\outside", "bad\x00key", aferoTempPrefix + "reserved"} {
		if err := b.Put(ctx, key, strings.NewReader("x"), 1); err == nil {
			t.Errorf("accepted invalid key %q", key)
		}
	}
	if err := b.Put(ctx, "key", strings.NewReader("x"), 1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(ctx)
	r, err := b.Get(ctx, "key")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	cancel()
	if _, err := r.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("read ignored cancellation: %v", err)
	}
}

func TestAferoPublicationSyncFailureIsRetriedBeforeExists(t *testing.T) {
	fs := &faultAferoFS{Fs: afero.NewMemMapFs(), stage: "publish-sync", err: errors.New("directory sync failed")}
	b, err := NewAfero(fs, "/objects")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for range 2 {
		if err := b.PutImmutable(ctx, "key", strings.NewReader("first"), 5); !errors.Is(err, fs.err) {
			t.Fatalf("publication durability failure hidden: %v", err)
		}
	}
	fs.stage = ""
	if err := b.PutImmutable(ctx, "key", strings.NewReader("other"), 5); !errors.Is(err, ErrExists) {
		t.Fatalf("durable existing publication: %v", err)
	}
	got, err := afero.ReadFile(fs, "/objects/key")
	if err != nil || string(got) != "first" {
		t.Fatalf("retry replaced published object: %q %v", got, err)
	}
}

func TestBackendLexicalPrefixes(t *testing.T) {
	local, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	fs, err := NewAfero(afero.NewMemMapFs(), "/objects")
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{"local": local, "memory": NewMemory(), "afero": fs} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			for _, key := range []string{"chunks/aa", "chunks/ab/one", "chunks/ab/two", "chunks/b", "chunks-other/x"} {
				if err := b.Put(ctx, key, strings.NewReader("x"), 1); err != nil {
					t.Fatal(err)
				}
			}
			for prefix, count := range map[string]int{"": 5, "chunks": 5, "chunks/": 4, "chunks/a": 3, "chunks/aa": 1, "chunks/ab/": 2, "missing": 0} {
				objects, err := b.List(ctx, prefix)
				if err != nil || len(objects) != count {
					t.Errorf("List(%q): count=%d want=%d err=%v", prefix, len(objects), count, err)
				}
			}
		})
	}
}
