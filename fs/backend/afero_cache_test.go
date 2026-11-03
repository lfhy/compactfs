package backend

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cache"
	"github.com/spf13/afero"
)

type observedAferoFS struct {
	afero.Fs
	opens, closes atomic.Int64
	decorate      func(afero.File) afero.File
}

func (fs *observedAferoFS) Open(name string) (afero.File, error) {
	f, err := fs.Fs.Open(name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return f, nil
	}
	fs.opens.Add(1)
	f = &observedAferoFile{File: f, owner: fs}
	if fs.decorate != nil {
		f = fs.decorate(f)
	}
	return f, nil
}

type observedAferoFile struct {
	afero.File
	owner *observedAferoFS
}

func (f *observedAferoFile) Close() error {
	f.owner.closes.Add(1)
	return f.File.Close()
}

type interruptedAferoFile struct {
	afero.File
	beforeRead func()
	readErr    error
	seekErr    error
}

func (f *interruptedAferoFile) Read(p []byte) (int, error) {
	if f.beforeRead != nil {
		fn := f.beforeRead
		f.beforeRead = nil
		fn()
	}
	if f.readErr != nil && len(p) > 0 {
		n, _ := f.File.Read(p[:1])
		err := f.readErr
		f.readErr = nil
		return n, err
	}
	return f.File.Read(p)
}

func (f *interruptedAferoFile) Seek(offset int64, whence int) (int64, error) {
	if f.seekErr != nil {
		return 0, f.seekErr
	}
	return f.File.Seek(offset, whence)
}

func readAferoObject(t *testing.T, b *Afero, key string) string {
	t.Helper()
	r, err := b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	if err = errors.Join(err, r.Close()); err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestAferoCacheHitsReplacementAndDeletion(t *testing.T) {
	for _, disk := range []bool{false, true} {
		name := "memory"
		if disk {
			name = "disk"
		}
		t.Run(name, func(t *testing.T) {
			fs := &observedAferoFS{Fs: afero.NewMemMapFs()}
			root := "/objects"
			if disk {
				fs.Fs, root = afero.NewOsFs(), filepath.Join(t.TempDir(), "objects")
			}
			b, err := NewAfero(fs, root, AferoOptions{CacheRoot: t.TempDir(), CacheBytes: 64})
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			if err := b.Put(ctx, "key", strings.NewReader("old"), 3); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"key", "dir/../key", "key"} {
				if got := readAferoObject(t, b, key); got != "old" {
					t.Fatalf("cached read = %q", got)
				}
			}
			if fs.opens.Load() != 1 || fs.closes.Load() != 1 {
				t.Fatal("cache hit reopened the source or fill leaked its handle")
			}
			held, err := b.Get(ctx, "key")
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			if err := b.Put(ctx, "dir/../key", strings.NewReader("new"), 3); err != nil {
				t.Fatal(err)
			}
			old, err := io.ReadAll(held)
			if err != nil || string(old) != "old" {
				t.Fatalf("invalidating cache changed an owned reader: %q %v", old, err)
			}
			if got := readAferoObject(t, b, "key"); got != "new" {
				t.Fatalf("replacement left a stale cache hit: %q", got)
			}
			if err := b.PutImmutable(ctx, "key", strings.NewReader("loser"), 5); !errors.Is(err, ErrExists) {
				t.Fatalf("immutable replacement: %v", err)
			}
			if err := b.Put(ctx, "key", strings.NewReader("bad"), 4); err == nil {
				t.Fatal("accepted a short replacement")
			}
			if got := readAferoObject(t, b, "key"); got != "new" || fs.opens.Load() != 2 {
				t.Fatal("unsuccessful writes changed or invalidated the cached winner")
			}
			if err := b.Delete(ctx, "key"); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Get(ctx, "key"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("deleted object remained cached: %v", err)
			}
		})
	}
}

func TestAferoCacheCapacityAndOversizeFallback(t *testing.T) {
	fs := &observedAferoFS{Fs: afero.NewMemMapFs()}
	b, err := NewAfero(fs, "/objects", AferoOptions{CacheRoot: t.TempDir(), CacheBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, data := range []string{"aaaa", "bbbb", "oversized"} {
		if err := b.Put(ctx, data, strings.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	held, err := b.Get(ctx, "aaaa")
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if got := readAferoObject(t, b, "bbbb"); got != "bbbb" {
		t.Fatalf("second object = %q", got)
	}
	data, err := io.ReadAll(held)
	if err != nil || string(data) != "aaaa" {
		t.Fatalf("eviction invalidated an owned reader: %q %v", data, err)
	}
	if got := readAferoObject(t, b, "aaaa"); got != "aaaa" || fs.opens.Load() != 3 {
		t.Fatal("evicted object was not fetched again")
	}
	for range 2 {
		if got := readAferoObject(t, b, "oversized"); got != "oversized" {
			t.Fatalf("oversized cache bypass lost bytes: %q", got)
		}
	}
	usage, err := b.cache.Usage(ctx)
	if err != nil || usage.Bytes != 4 || usage.Files != 1 || fs.opens.Load() != 5 || fs.closes.Load() != 5 {
		t.Fatalf("cache exceeded capacity, cached an oversized object or leaked source: %+v %v", usage, err)
	}
}

func TestAferoSharedCacheIsolatesSourcesAndReopenedInstances(t *testing.T) {
	shared, err := cache.New(t.TempDir(), 64)
	if err != nil {
		t.Fatal(err)
	}
	source := afero.NewMemMapFs()
	first, err := NewAfero(source, "/objects", AferoOptions{Cache: shared})
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewAfero(afero.NewMemMapFs(), "/objects", AferoOptions{Cache: shared})
	if err != nil {
		t.Fatal(err)
	}
	for b, want := range map[*Afero]string{first: "first", second: "second"} {
		if err := b.Put(context.Background(), "same", strings.NewReader(want), int64(len(want))); err != nil {
			t.Fatal(err)
		}
		if got := readAferoObject(t, b, "same"); got != want {
			t.Fatal("shared cache crossed filesystem identities")
		}
	}
	if got := readAferoObject(t, first, "same"); got != "first" {
		t.Fatal("another filesystem invalidated the first source's cache")
	}
	// The old instance is no longer used. Simulate a changed source before a
	// new instance opens it, leaving the earlier read cache on disk.
	if err := afero.WriteFile(source, "/objects/same", []byte("reopened"), 0o600); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewAfero(source, "/objects", AferoOptions{Cache: shared})
	if err != nil {
		t.Fatal(err)
	}
	if got := readAferoObject(t, reopened, "same"); got != "reopened" {
		t.Fatalf("reopening reused stale cached content: %q", got)
	}
}

func TestAferoCacheFailureFallsBackAndPreventsStaleMutation(t *testing.T) {
	fs := afero.NewMemMapFs()
	root := filepath.Join(t.TempDir(), "cache")
	b, err := NewAfero(fs, "/objects", AferoOptions{CacheRoot: root, CacheBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := b.Put(ctx, "key", strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	if got := readAferoObject(t, b, "key"); got != "old" {
		t.Fatal(got)
	}
	if err := os.Rename(root, root+"-saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(root, []byte("block cache access"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readAferoObject(t, b, "key"); got != "old" {
		t.Fatal("cache read/fill failure hid source data")
	}
	if err := b.Put(ctx, "key", strings.NewReader("new"), 3); err == nil {
		t.Fatal("replacement succeeded without invalidating cache")
	}
	if err := b.Delete(ctx, "key"); err == nil {
		t.Fatal("deletion succeeded without invalidating cache")
	}
	data, err := afero.ReadFile(fs, "/objects/key")
	if err != nil || string(data) != "old" {
		t.Fatal("failed invalidation changed the authoritative object")
	}
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(root+"-saved", root); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, "key", strings.NewReader("new"), 3); err != nil {
		t.Fatal(err)
	}
	if got := readAferoObject(t, b, "key"); got != "new" {
		t.Fatal("retry exposed the old cache value")
	}
}

func TestAferoPartialCacheFillRewindsOrReopensSource(t *testing.T) {
	for _, seekFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "rewind", true: "reopen"}[seekFails], func(t *testing.T) {
			fs := &observedAferoFS{Fs: afero.NewMemMapFs()}
			fs.decorate = func(f afero.File) afero.File {
				if fs.opens.Load() != 1 {
					return f
				}
				interrupted := &interruptedAferoFile{File: f, readErr: io.ErrUnexpectedEOF}
				if seekFails {
					interrupted.seekErr = errors.New("seek unavailable")
				}
				return interrupted
			}
			b, err := NewAfero(fs, "/objects", AferoOptions{CacheRoot: t.TempDir(), CacheBytes: 64})
			if err != nil {
				t.Fatal(err)
			}
			if err := b.Put(context.Background(), "key", strings.NewReader("complete"), 8); err != nil {
				t.Fatal(err)
			}
			if got := readAferoObject(t, b, "key"); got != "complete" {
				t.Fatalf("failed fill left source at a partial offset: %q", got)
			}
			usage, err := b.cache.Usage(context.Background())
			if err != nil || usage.Bytes != 0 || usage.Files != 0 {
				t.Fatalf("partial fill was published or leaked a temporary file: %+v %v", usage, err)
			}
			if got := readAferoObject(t, b, "key"); got != "complete" || fs.opens.Load() != fs.closes.Load() {
				t.Fatal("retry lost source data or leaked handles")
			}
		})
	}
}

func TestAferoCancelledCacheFillClosesSource(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fs := &observedAferoFS{Fs: afero.NewMemMapFs()}
	fs.decorate = func(f afero.File) afero.File {
		return &interruptedAferoFile{File: f, beforeRead: cancel}
	}
	b, err := NewAfero(fs, "/objects", AferoOptions{CacheRoot: t.TempDir(), CacheBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, "key", strings.NewReader("complete"), 8); err != nil {
		t.Fatal(err)
	}
	if r, err := b.Get(ctx, "key"); !errors.Is(err, context.Canceled) || r != nil {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("fill ignored cancellation: %v", err)
	}
	usage, err := b.cache.Usage(context.Background())
	if err != nil || usage.Files != 0 || fs.opens.Load() != fs.closes.Load() {
		t.Fatalf("cancelled fill leaked cache files or source handles: %+v %v", usage, err)
	}
}

func TestAferoConcurrentFillAndReplacement(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	fs := &observedAferoFS{Fs: afero.NewMemMapFs()}
	fs.decorate = func(f afero.File) afero.File {
		if fs.opens.Load() != 1 {
			return f
		}
		return &interruptedAferoFile{File: f, beforeRead: func() { close(entered); <-resume }}
	}
	b, err := NewAfero(fs, "/objects", AferoOptions{CacheRoot: t.TempDir(), CacheBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := b.Put(ctx, "key", strings.NewReader("old"), 3); err != nil {
		t.Fatal(err)
	}
	readDone := make(chan error, 1)
	go func() {
		r, err := b.Get(ctx, "key")
		if err == nil {
			var data []byte
			data, err = io.ReadAll(r)
			err = errors.Join(err, r.Close())
			if string(data) != "old" {
				err = errors.Join(err, errors.New("initial read lost its source snapshot"))
			}
		}
		readDone <- err
	}()
	select {
	case <-entered:
	case err := <-readDone:
		t.Fatalf("initial read ended before filling: %v", err)
	case <-time.After(3 * time.Second):
		close(resume)
		t.Fatal("initial read never entered its fill")
	}
	writeDone := make(chan error, 1)
	go func() { writeDone <- b.Put(ctx, "key", strings.NewReader("new"), 3) }()
	select {
	case err := <-writeDone:
		close(resume)
		<-readDone
		t.Fatalf("replacement passed an active cache fill: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(resume)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if got := readAferoObject(t, b, "key"); got != "new" {
		t.Fatalf("old fill overwrote replacement's invalidation: %q", got)
	}
}

func TestAferoInvalidCacheOptions(t *testing.T) {
	shared, err := cache.New(t.TempDir(), 64)
	if err != nil {
		t.Fatal(err)
	}
	for _, options := range [][]AferoOptions{
		{{CacheRoot: t.TempDir()}}, {{CacheBytes: 64}}, {{CacheRoot: t.TempDir(), CacheBytes: -1}},
		{{Cache: shared, CacheRoot: t.TempDir()}}, {{Cache: shared, CacheBytes: 64}}, {{}, {}},
	} {
		if _, err := NewAfero(afero.NewMemMapFs(), "/objects", options...); err == nil {
			t.Fatal("accepted conflicting or incomplete cache options")
		}
	}
}
