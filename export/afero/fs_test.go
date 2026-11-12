package afero_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"github.com/lfhy/compactfs/codec"
	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	afero "github.com/spf13/afero"
)

type fixture struct {
	fs      *compactafero.FS
	storage *core.FileSystem
	close   func()
}

func openFixture(t *testing.T, root string, staged bool, algorithm codec.Codec, limit int64, options ...compactafero.Options) fixture {
	t.Helper()
	engine, err := meta.OpenLog(filepath.Join(root, "metadata.log"), meta.LogOptions{SyncPolicy: meta.SyncNever})
	if err != nil {
		t.Fatal(err)
	}
	namespace, err := meta.OpenNamespace(context.Background(), engine)
	if err != nil {
		t.Fatal(err)
	}
	objects, err := backend.NewLocal(filepath.Join(root, "backend"))
	if err != nil {
		t.Fatal(err)
	}
	var raw *writer.Store
	if staged {
		raw, err = writer.Open(filepath.Join(root, "cache", "writeback"), 1<<20, filepath.Join(root, "metadata.log"))
		if err != nil {
			t.Fatal(err)
		}
	}
	storage, err := core.New(core.Config{Namespace: namespace,
		Chunks: &chunk.Store{Backend: objects, Codec: algorithm, MaxAttempts: 1}, Staging: raw,
		ChunkSize: 1024, QuotaBytes: limit, Workers: 2, WriteQueue: 4,
		Read: &core.ReadConfig{CacheBytes: 16 << 10, Workers: 2, Ahead: 1}})
	if err != nil {
		t.Fatal(err)
	}
	view, err := compactafero.New(storage, options...)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	close := func() {
		once.Do(func() {
			if err := view.Close(); err != nil {
				t.Error(err)
			}
			if err := storage.Close(); err != nil {
				t.Error(err)
			}
			if raw != nil {
				if err := raw.Close(); err != nil {
					t.Error(err)
				}
			}
			if err := engine.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	t.Cleanup(close)
	return fixture{fs: view, storage: storage, close: close}
}

func testFixture(t *testing.T, staged bool) fixture {
	t.Helper()
	return openFixture(t, t.TempDir(), staged, codec.Raw{}, 0)
}

func TestAferoHelpersAndIOFS(t *testing.T) {
	for _, staged := range []bool{false, true} {
		for _, name := range []string{"raw", "gzip"} {
			t.Run(fmt.Sprintf("%s/staged=%t", name, staged), func(t *testing.T) {
				var algorithm codec.Codec = codec.Raw{}
				if name == "gzip" {
					var err error
					algorithm, err = codec.NewGzip(1)
					if err != nil {
						t.Fatal(err)
					}
				}
				x := openFixture(t, t.TempDir(), staged, algorithm, 0)
				if err := x.fs.MkdirAll("/docs/deep", 0o750); err != nil {
					t.Fatal(err)
				}
				data := bytes.Repeat([]byte("application content\n"), 215)
				if err := afero.WriteFile(x.fs, "/docs/deep/data.txt", data, 0o640); err != nil {
					t.Fatal(err)
				}
				got, err := afero.ReadFile(x.fs, "docs/deep/data.txt")
				if err != nil || !bytes.Equal(got, data) {
					t.Fatalf("afero ReadFile: %v, %d bytes", err, len(got))
				}
				var walked []string
				if err := afero.Walk(x.fs, "/docs", func(name string, _ os.FileInfo, err error) error {
					walked = append(walked, name)
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(walked, []string{"/docs", "/docs/deep", "/docs/deep/data.txt"}) {
					t.Fatal(walked)
				}
				if err := fstest.TestFS(afero.NewIOFS(x.fs), "docs/deep/data.txt"); err != nil {
					t.Fatal(err)
				}
				base := afero.NewBasePathFs(x.fs, "/docs")
				if got, err := afero.ReadFile(base, "deep/data.txt"); err != nil || !bytes.Equal(got, data) {
					t.Fatalf("BasePathFs: %v", err)
				}
				if err := afero.WriteFile(afero.NewReadOnlyFs(x.fs), "new", data, 0o600); !errors.Is(err, os.ErrPermission) {
					t.Fatalf("ReadOnlyFs: %v", err)
				}
			})
		}
	}
}

func TestOpenFlagsErrorsAndPermissions(t *testing.T) {
	x := testFixture(t, false)
	if err := afero.WriteFile(x.fs, "file", []byte("original"), 0o640); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		flag int
		want error
	}{
		{"file", os.O_CREATE | os.O_EXCL | os.O_WRONLY, os.ErrExist},
		{"missing", os.O_RDONLY, os.ErrNotExist},
		{"missing/child", os.O_CREATE | os.O_WRONLY, os.ErrNotExist},
		{"file/child", os.O_RDONLY, syscall.ENOTDIR},
		{"file/", os.O_RDONLY, syscall.ENOTDIR},
		{"bad\x00name", os.O_RDONLY, os.ErrInvalid},
		{"", os.O_RDONLY, os.ErrNotExist},
		{"file", os.O_TRUNC, os.ErrInvalid},
		{"file", os.O_WRONLY | os.O_RDWR, os.ErrInvalid},
		{"file", 1 << 29, os.ErrInvalid},
		{"/", os.O_WRONLY, syscall.EISDIR},
	} {
		file, err := x.fs.OpenFile(tc.name, tc.flag, 0o600)
		if file != nil || !errors.Is(err, tc.want) {
			t.Fatalf("OpenFile(%q, %d): %v; want %v", tc.name, tc.flag, err, tc.want)
		}
		var detail *os.PathError
		if !errors.As(err, &detail) || detail.Path != tc.name || detail.Op != "open" {
			t.Fatalf("path error: %v", err)
		}
	}
	readOnly, err := x.fs.Open("file")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readOnly.Write([]byte("bad")); !errors.Is(err, syscall.EBADF) {
		t.Fatal(err)
	}
	if err := readOnly.Truncate(0); !errors.Is(err, syscall.EBADF) {
		t.Fatal(err)
	}
	if err := readOnly.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := readOnly.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	if err := readOnly.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	writeOnly, err := x.fs.OpenFile("file", os.O_WRONLY, 0o777)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeOnly.Read(make([]byte, 1)); !errors.Is(err, syscall.EBADF) {
		t.Fatal(err)
	}
	if _, err := writeOnly.WriteString("new"); err != nil {
		t.Fatal(err)
	}
	if err := writeOnly.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := afero.ReadFile(x.fs, "file")
	if err != nil || string(got) != "newginal" {
		t.Fatalf("write without truncation: %q %v", got, err)
	}
	info, err := x.fs.Stat("file")
	if err != nil || info.Mode() != 0o640 {
		t.Fatalf("existing file mode changed: %v %v", info, err)
	}
	file, err := x.fs.Create("file")
	if err != nil {
		t.Fatal(err)
	}
	if info, err := file.Stat(); err != nil || info.Size() != 0 {
		t.Fatalf("Create did not truncate: %v %v", info, err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOffsetsSparseTruncateAndSharedVisibility(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			x := testFixture(t, staged)
			file, err := x.fs.Create("file")
			if err != nil {
				t.Fatal(err)
			}
			other, err := x.fs.OpenFile("file", os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			original := bytes.Repeat([]byte("0123456789"), 130)
			if _, err := file.Write(original); err != nil {
				t.Fatal(err)
			}
			if info, err := other.Stat(); err != nil || info.Size() != int64(len(original)) {
				t.Fatalf("other handle buffered size: %v %v", info, err)
			}
			if info, err := x.fs.Stat("file"); err != nil || info.Size() != int64(len(original)) {
				t.Fatalf("filesystem buffered size: %v %v", info, err)
			}
			if _, err := file.Seek(1022, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteString("PATCH"); err != nil {
				t.Fatal(err)
			}
			copy(original[1022:], "PATCH")
			read := make([]byte, len(original))
			if _, err := other.ReadAt(read, 0); err != nil || !bytes.Equal(read, original) {
				t.Fatalf("shared buffered read: %v", err)
			}
			if off, err := file.Seek(0, io.SeekCurrent); err != nil || off != 1027 {
				t.Fatalf("Write offset: %d %v", off, err)
			}
			if _, err := file.ReadAt(read[:2], 0); err != nil {
				t.Fatal(err)
			}
			if off, _ := file.Seek(0, io.SeekCurrent); off != 1027 {
				t.Fatalf("ReadAt changed offset: %d", off)
			}
			if off, err := file.Seek(-2, io.SeekEnd); err != nil || off != 1298 {
				t.Fatalf("SeekEnd: %d %v", off, err)
			}
			if _, err := other.WriteAt([]byte("tail"), 2200); err != nil {
				t.Fatal(err)
			}
			if err := other.Truncate(1100); err != nil {
				t.Fatal(err)
			}
			if err := file.Truncate(2300); err != nil {
				t.Fatal(err)
			}
			want := make([]byte, 2300)
			copy(want, original[:1100])
			data := make([]byte, 2301)
			if n, err := file.ReadAt(data, 0); n != 2300 || !errors.Is(err, io.EOF) || !bytes.Equal(data[:n], want) {
				t.Fatalf("truncate zero fill: n=%d, err=%v", n, err)
			}
			if off, _ := file.Seek(0, io.SeekCurrent); off != 1298 {
				t.Fatalf("Truncate changed offset: %d", off)
			}
			if _, err := file.Seek(math.MaxInt64, io.SeekStart); err != nil {
				t.Fatal(err)
			}
			if _, err := file.Seek(1, io.SeekCurrent); !errors.Is(err, os.ErrInvalid) {
				t.Fatalf("Seek overflow: %v", err)
			}
			if _, err := file.ReadAt(data[:1], -1); !errors.Is(err, os.ErrInvalid) {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(data[:1], -1); !errors.Is(err, os.ErrInvalid) {
				t.Fatal(err)
			}
			if err := other.Close(); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := afero.ReadFile(x.fs, "file")
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("reopened content: %v", err)
			}
		})
	}
}

func TestConcurrentAppendUsesSharedInode(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			x := testFixture(t, staged)
			if err := afero.WriteFile(x.fs, "append", nil, 0o600); err != nil {
				t.Fatal(err)
			}
			reader, err := x.fs.Open("append")
			if err != nil {
				t.Fatal(err)
			}
			const workers, messages = 8, 30
			stopReader, readerDone := make(chan struct{}), make(chan struct{})
			var stop sync.Once
			stopReads := func() {
				stop.Do(func() { close(stopReader) })
				<-readerDone
			}
			t.Cleanup(stopReads)
			go func() {
				defer close(readerDone)
				data := make([]byte, 21)
				for {
					select {
					case <-stopReader:
						return
					default:
					}
					n, err := reader.ReadAt(data, 0)
					if err != nil && !errors.Is(err, io.EOF) {
						t.Error(err)
						return
					}
					if n%7 != 0 {
						t.Errorf("append exposed partial record: %d bytes", n)
						return
					}
					for offset := 0; offset < n; offset += 7 {
						if data[offset+2] != ':' || data[offset+6] != '\n' {
							t.Errorf("append exposed torn record: %q", data[:n])
							return
						}
					}
				}
			}()
			var wg sync.WaitGroup
			for worker := 0; worker < workers; worker++ {
				file, err := x.fs.OpenFile("append", os.O_WRONLY|os.O_APPEND, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt([]byte("wrong"), 0); !errors.Is(err, os.ErrInvalid) {
					t.Fatalf("WriteAt with O_APPEND: %v", err)
				}
				wg.Add(1)
				go func(id int, file afero.File) {
					defer wg.Done()
					for sequence := 0; sequence < messages; sequence++ {
						if _, err := file.WriteString(fmt.Sprintf("%02d:%03d\n", id, sequence)); err != nil {
							t.Error(err)
							break
						}
					}
					if err := file.Close(); err != nil {
						t.Error(err)
					}
				}(worker, file)
			}
			wg.Wait()
			stopReads()
			data, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
			var want []string
			for worker := 0; worker < workers; worker++ {
				for sequence := 0; sequence < messages; sequence++ {
					want = append(want, fmt.Sprintf("%02d:%03d", worker, sequence))
				}
			}
			sort.Strings(lines)
			sort.Strings(want)
			if !reflect.DeepEqual(lines, want) {
				t.Fatalf("append lost or overwrote records: got %d, want %d", len(lines), len(want))
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestDirectoryCursorsAndNamespaceOperations(t *testing.T) {
	x := testFixture(t, true)
	if err := x.fs.MkdirAll("dir/sub", 0o750); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Mkdir("dir", 0o755); !errors.Is(err, os.ErrExist) {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "b"} {
		if err := afero.WriteFile(x.fs, "dir/"+name, []byte(name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directory, err := x.fs.Open("dir")
	if err != nil {
		t.Fatal(err)
	}
	if items, err := directory.Readdirnames(1); err != nil || !reflect.DeepEqual(items, []string{"a"}) {
		t.Fatalf("first directory item: %v %v", items, err)
	}
	if items, err := directory.(fs.ReadDirFile).ReadDir(2); err != nil || len(items) != 2 || items[0].Name() != "b" || !items[1].IsDir() {
		t.Fatalf("shared directory cursor: %v %v", items, err)
	}
	if _, err := directory.Readdir(1); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	if _, err := directory.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if items, err := directory.Readdir(-1); err != nil || len(items) != 3 {
		t.Fatalf("rewind directory: %v %v", items, err)
	}
	if err := directory.Close(); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Remove("dir"); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatal(err)
	}
	if err := x.fs.Rename("dir", "dir/sub/cycle"); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("directory cycle: %v", err)
	}
	file, err := x.fs.OpenFile("dir/b", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Remove("dir/b"); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("remove open file: %v", err)
	}
	if err := x.fs.RemoveAll("dir"); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("RemoveAll open subtree: %v", err)
	}
	if _, err := x.fs.Stat("dir/a"); err != nil {
		t.Fatalf("RemoveAll deleted before busy preflight: %v", err)
	}
	if err := x.fs.Rename("dir/a", "dir/b"); !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("replace open target: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Rename("dir/a", "dir/b"); err != nil {
		t.Fatal(err)
	}
	if got, err := afero.ReadFile(x.fs, "dir/b"); err != nil || string(got) != "a" {
		t.Fatalf("replaced target: %q %v", got, err)
	}
	if err := x.fs.RemoveAll("dir"); err != nil {
		t.Fatal(err)
	}
	if _, err := x.fs.Stat("dir"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err := x.fs.RemoveAll("missing"); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.Remove("/"); !errors.Is(err, syscall.EBUSY) {
		t.Fatal(err)
	}
	if err := x.fs.MkdirAll("again/sub", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := x.fs.RemoveAll("/"); err != nil {
		t.Fatal(err)
	}
	if items, err := afero.ReadDir(x.fs, "/"); err != nil || len(items) != 0 {
		t.Fatalf("clear virtual root: %v %v", items, err)
	}
}

func TestRenameAndAttributesPreserveOpenWrites(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			x := testFixture(t, staged)
			file, err := x.fs.Create("before")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteString("pending"); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Chmod("before", 0o640|os.ModeSetgid); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Chown("before", 321, 654); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Chown("before", -1, 655); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Rename("before", "after"); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteString(" tail"); err != nil {
				t.Fatal(err)
			}
			modified := time.Unix(1700000000, 123).UTC()
			accessed := time.Unix(-1, 987654321).UTC()
			if err := x.fs.Chtimes("after", accessed, modified); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := x.fs.Stat("before"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("pending writes resurrected old name: %v", err)
			}
			if got, err := afero.ReadFile(x.fs, "after"); err != nil || string(got) != "pending tail" {
				t.Fatalf("renamed content: %q %v", got, err)
			}
			info, err := x.fs.Stat("after")
			if err != nil || info.Mode() != 0o640|os.ModeSetgid || !info.ModTime().Equal(modified) {
				t.Fatalf("renamed metadata: %v %v", info, err)
			}
			entry := info.Sys().(*meta.Entry)
			if entry.UID != 321 || entry.GID != 655 || len(entry.Chunks) != 0 || !entry.AccessTime.Equal(accessed) || entry.ChangeTime.IsZero() {
				t.Fatalf("owner metadata: %+v", entry)
			}
		})
	}
}

func TestPersistentReopenAndAdapterOwnership(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			root := t.TempDir()
			gz, err := codec.NewGzip(1)
			if err != nil {
				t.Fatal(err)
			}
			x := openFixture(t, root, staged, gz, 0)
			data := bytes.Repeat([]byte("persistent gzip content\n"), 250)
			if err := afero.WriteFile(x.fs, "data", data, 0o640); err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Sync(context.Background()); err != nil {
				t.Fatal(err)
			}
			active, err := x.fs.Open("data")
			if err != nil {
				t.Fatal(err)
			}
			if err := x.fs.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := active.Read(make([]byte, 1)); !errors.Is(err, os.ErrClosed) {
				t.Fatalf("handle survived adapter shutdown: %v", err)
			}
			if _, err := x.fs.Open("data"); !errors.Is(err, os.ErrClosed) {
				t.Fatal(err)
			}
			coreFile, err := x.storage.OpenFile(context.Background(), 1, "data")
			if err != nil {
				t.Fatalf("adapter closed caller engine: %v", err)
			}
			if err := coreFile.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			x.close()
			// Reopen without any raw cache: all bytes must come from the backend.
			reopened := openFixture(t, root, false, gz, 0)
			got, err := afero.ReadFile(reopened.fs, "data")
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("backend-only reopen: %v", err)
			}
		})
	}
}

func TestQuotaCancellationAndConstructorErrors(t *testing.T) {
	if _, err := compactafero.New(nil); err == nil {
		t.Fatal("nil storage accepted")
	}
	x := openFixture(t, t.TempDir(), true, codec.Raw{}, 5)
	file, err := x.fs.Create("quota")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString("too large"); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("quota: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	view, err := compactafero.New(x.storage, compactafero.Options{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := view.Open("quota"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled interface context: %v", err)
	}
	if err := view.Close(); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled close falsely confirmed persistence: %v", err)
	}
}
