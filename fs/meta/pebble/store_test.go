package pebble

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
)

func testStore(t *testing.T) (*Store, string) {
	t.Helper()
	directory := filepath.Join(t.TempDir(), "metadata")
	s, err := Open(directory, Options{CacheBytes: 4 << 20, MemTableBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s, directory
}

func create(t *testing.T, s *Store, parent uint64, name string, kind meta.Kind) Attr {
	t.Helper()
	a, err := s.Create(context.Background(), parent, name, Attr{Kind: kind, Mode: 0644, Size: 19})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestLinksRenameAndReopen(t *testing.T) {
	s, path := testStore(t)
	ctx := context.Background()
	a := create(t, s, 1, "a", meta.KindFile)
	if err := s.Link(ctx, a.Inode, 1, "link"); err != nil {
		t.Fatal(err)
	}
	if err := s.Rename(ctx, 1, "a", 1, "link"); err != nil {
		t.Fatal(err)
	}
	if page, err := s.ReadDir(ctx, 1, "", 10); err != nil || len(page) != 2 {
		t.Fatal("rename of two links must do nothing", page, err)
	}
	b := create(t, s, 1, "b", meta.KindFile)
	if err := s.Rename(ctx, 1, "link", 1, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAttr(ctx, b.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("replaced inode survives", err)
	}
	if err := s.Unlink(ctx, 1, "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Lookup(ctx, 1, "b")
	if err != nil || got.Inode != a.Inode || got.Nlink != 1 || got.Size != 19 || got.Parent != 0 {
		t.Fatal("reopened hardlink attributes", got, err)
	}
	if err := reopened.Unlink(ctx, 1, "b"); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.GetAttr(ctx, a.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("last unlink did not retire inode", err)
	}
}

func TestDirectoryMoveAtomicityAndLinks(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	p := create(t, s, 1, "p", meta.KindDirectory)
	q := create(t, s, 1, "q", meta.KindDirectory)
	child := create(t, s, p.Inode, "child", meta.KindDirectory)
	create(t, s, child.Inode, "file", meta.KindFile)
	if err := s.Rename(ctx, 1, "p", child.Inode, "cycle"); !errors.Is(err, ErrCycle) {
		t.Fatal("cycle", err)
	}
	if err := s.Rmdir(ctx, p.Inode, "child"); !errors.Is(err, ErrNotEmpty) {
		t.Fatal("nonempty rmdir", err)
	}
	if err := s.Unlink(ctx, 1, "p"); !errors.Is(err, meta.ErrIsDirectory) {
		t.Fatal("unlink directory", err)
	}
	target := create(t, s, q.Inode, "target", meta.KindDirectory)
	if err := s.Rename(ctx, p.Inode, "child", q.Inode, "target"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAttr(ctx, target.Inode); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("target inode survives", err)
	}
	for ino, links := range map[uint64]uint32{1: 4, p.Inode: 2, q.Inode: 3, child.Inode: 2} {
		a, err := s.GetAttr(ctx, ino)
		if err != nil || a.Nlink != links {
			t.Fatalf("inode %d: %+v %v, want nlink %d", ino, a, err, links)
		}
	}
	moved, err := s.Lookup(ctx, q.Inode, "target")
	if err != nil || moved.Inode != child.Inode || moved.Parent != q.Inode {
		t.Fatal("move", moved, err)
	}
	if err := s.Rename(ctx, child.Inode, "file", 1, "p"); !errors.Is(err, meta.ErrIsDirectory) {
		t.Fatal("incompatible replacement", err)
	}
	if _, err := s.Lookup(ctx, child.Inode, "file"); err != nil {
		t.Fatal("failed rename changed source", err)
	}
}

func TestPagesDeletedCursorAndBoundaries(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	for i := 100; i >= 0; i-- {
		create(t, s, 1, fmt.Sprintf("f%03d", i), meta.KindFile)
	}
	var cursor string
	for start := 0; start < 101; {
		page, err := s.ReadDir(ctx, 1, cursor, 7)
		if err != nil || len(page) == 0 || len(page) > 7 {
			t.Fatal(page, err)
		}
		for _, entry := range page {
			if entry.Name != fmt.Sprintf("f%03d", start) || entry.Attr.Size != 19 {
				t.Fatal("page order or borrowed memory", entry, start)
			}
			start++
		}
		cursor = page[len(page)-1].Name
		if err := s.Unlink(ctx, 1, cursor); err != nil {
			t.Fatal(err)
		}
	}
	if page, err := s.ReadDir(ctx, 1, cursor, 7); err != nil || len(page) != 0 {
		t.Fatal("end", page, err)
	}
	if _, err := s.ReadDir(ctx, 1, "", 0); err == nil {
		t.Fatal("zero page size accepted")
	}
	f, _ := s.Lookup(ctx, 1, "f000")
	if _, err := s.ReadDir(ctx, f.Inode, "", 7); !errors.Is(err, meta.ErrNotDirectory) {
		t.Fatal("readdir file", err)
	}
}

func TestConcurrentCreateAndRenameSnapshots(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Go(func() {
			_, err := s.Create(ctx, 1, "same", Attr{Kind: meta.KindFile, Mode: 0644})
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, meta.ErrExists) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatal("duplicate creation", wins.Load())
	}
	stop := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				page, err := s.ReadDir(ctx, 1, "", 10)
				if err != nil || len(page) != 1 || page[0].Attr.Inode != 2 {
					t.Error("torn dentry/inode snapshot", page, err)
					return
				}
			}
		})
	}
	for i := 0; i < 100; i++ {
		if err := s.Rename(ctx, 1, "same", 1, "other"); err != nil {
			t.Error(err)
			break
		}
		if err := s.Rename(ctx, 1, "other", 1, "same"); err != nil {
			t.Error(err)
			break
		}
	}
	close(stop)
	wg.Wait()
	if m, err := s.Metrics(); err != nil || m.Snapshots.Count != 0 {
		t.Fatal("leaked snapshot", m, err)
	}
}

func TestCancellationAndClose(t *testing.T) {
	s, _ := testStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Create(ctx, 1, "canceled", Attr{Kind: meta.KindFile}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.Lookup(context.Background(), 1, "canceled"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAttr(context.Background(), 1); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestMixedConcurrentMutations(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	var wg sync.WaitGroup
	for worker := 0; worker < 32; worker++ {
		wg.Go(func() {
			parent, err := s.Create(ctx, 1, fmt.Sprintf("d%02d", worker), Attr{Kind: meta.KindDirectory, Mode: 0755})
			if err != nil {
				t.Error(err)
				return
			}
			for i := 0; i < 16; i++ {
				a, err := s.Create(ctx, parent.Inode, "a", Attr{Kind: meta.KindFile, Mode: 0644})
				if err == nil {
					err = s.Link(ctx, a.Inode, parent.Inode, "b")
				}
				if err == nil {
					err = s.Rename(ctx, parent.Inode, "a", parent.Inode, "c")
				}
				if err == nil {
					err = s.Unlink(ctx, parent.Inode, "b")
				}
				if err == nil {
					err = s.Unlink(ctx, parent.Inode, "c")
				}
				if err != nil {
					t.Error(err)
					return
				}
				if _, err := s.GetAttr(ctx, a.Inode); !errors.Is(err, meta.ErrNotFound) {
					t.Error("leaked retired inode", a.Inode, err)
					return
				}
			}
			if err := s.Rmdir(ctx, 1, fmt.Sprintf("d%02d", worker)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	root, err := s.GetAttr(ctx, 1)
	if err != nil || root.Nlink != 2 {
		t.Fatal("unbalanced parent links", root, err)
	}
	page, err := s.ReadDir(ctx, 1, "", 256)
	if err != nil || len(page) != 0 {
		t.Fatal("mixed workload left dentries", page, err)
	}
}

func TestWALCrashRecovery(t *testing.T) {
	files := 100
	if value := os.Getenv("COMPACTFS_PEBBLE_CRASH_FILES"); value != "" {
		var err error
		files, err = strconv.Atoi(value)
		if err != nil || files < 2 {
			t.Fatal("invalid crash file count")
		}
	}

	if directory := os.Getenv("COMPACTFS_PEBBLE_CRASH_CHILD"); directory != "" {
		s, err := Open(directory, Options{NoSync: true, CacheBytes: 4 << 20, MemTableBytes: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		for i := 0; i < files; i++ {
			create(t, s, 1, fmt.Sprintf("f%03d", i), meta.KindFile)
		}
		if err := s.Flush(ctx); err != nil {
			t.Fatal(err)
		}
		a, _ := s.Lookup(ctx, 1, "f000")
		if err := s.Link(ctx, a.Inode, 1, "linked"); err != nil {
			t.Fatal(err)
		}
		if err := s.Rename(ctx, 1, "f001", 1, "replaced"); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(ctx); err != nil {
			t.Fatal(err)
		}
		fmt.Println("durable")
		// Leave a possibly incomplete later tail in the WAL at SIGKILL.
		for {
			if _, err := s.Create(ctx, 1, "tail", Attr{Kind: meta.KindFile}); err != nil {
				t.Fatal(err)
			}
			if err := s.Unlink(ctx, 1, "tail"); err != nil {
				t.Fatal(err)
			}
		}
	}
	directory := filepath.Join(t.TempDir(), "metadata")
	command := exec.Command(os.Args[0], "-test.run=^TestWALCrashRecovery$")
	command.Env = append(os.Environ(), "COMPACTFS_PEBBLE_CRASH_CHILD="+directory)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = command.Process.Kill(); _ = command.Wait() }()
	ready := make(chan bool, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "durable" {
				ready <- true
				return
			}
		}
		ready <- false
	}()
	select {
	case ok := <-ready:
		if !ok {
			t.Fatal("child exited before durability boundary")
		}
	case <-time.After(45 * time.Second):
		t.Fatal("child did not reach durability boundary")
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = command.Wait()
	s, err := Open(directory, Options{})
	if err != nil {
		t.Fatal("WAL recovery", err)
	}
	defer s.Close()
	ctx := context.Background()
	for i := 0; i < files; i++ {
		name := fmt.Sprintf("f%03d", i)
		if i == 1 {
			name = "replaced"
		}
		if _, err := s.Lookup(ctx, 1, name); err != nil {
			t.Fatal("lost synced record", name, err)
		}
	}
	linked, err := s.Lookup(ctx, 1, "linked")
	if err != nil || linked.Nlink != 2 {
		t.Fatal("lost hardlink", linked, err)
	}
	count, cursor := 0, ""
	for {
		page, err := s.ReadDir(ctx, 1, cursor, 256)
		if err != nil {
			t.Fatal("recovered directory", err)
		}
		if len(page) == 0 {
			break
		}
		count += len(page)
		cursor = page[len(page)-1].Name
	}
	if count < files+1 || count > files+2 {
		t.Fatal("orphan or invalid WAL tail", count)
	}
	t.Logf("SIGKILL recovery verified %d durable files, link and rename across SST/WAL", files)
}
