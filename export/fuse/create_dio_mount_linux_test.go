//go:build linux

package fuse

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
	"golang.org/x/sys/unix"
)

const createDIOClientMount = "COMPACTFS_TEST_CREATE_DIO_CLIENT_MOUNT"
const createDIOClientOrder = "COMPACTFS_TEST_CREATE_DIO_CLIENT_ORDER"

func TestMountedCreateReadAfterWrite(t *testing.T) {
	if mountpoint := os.Getenv(createDIOClientMount); mountpoint != "" {
		testCreateReadAfterWriteClient(t, mountpoint, os.Getenv(createDIOClientOrder))
		return
	}
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 to check created and reopened file coherence")
	}
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, staged := range []bool{false, true} {
			mode := "cached"
			if staged {
				mode = "cached-staging"
			}
			for _, order := range []string{"reader-first", "writer-first"} {
				t.Run(engine+"/"+mode+"/"+order, func(t *testing.T) {
					testMountedCreateReadAfterWrite(t, engine, staged, order)
				})
			}
		}
	}
}

func testMountedCreateReadAfterWrite(t *testing.T, engine string, staged bool, order string) {
	t.Helper()
	work := t.TempDir()
	var raw *writer.Store
	if staged {
		var err error
		raw, err = writer.Open(filepath.Join(work, "raw"), 8<<20, filepath.Join(work, "metadata"))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if raw != nil {
				if err := raw.Close(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	storage, err := core.New(core.Config{
		Metadata: &meta.Options{Path: filepath.Join(work, "metadata"), Engine: engine, CacheBytes: 8 << 20},
		Chunks:   &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}},
		Read:     &core.ReadConfig{},
	}, option.WithStaging(raw), option.WithChunkSize(4096), option.WithWorkers(2), option.WithSyncBackend(true))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if storage != nil {
			if err := storage.Close(); err != nil {
				t.Error(err)
			}
		}
	}()
	gate := &createWriteGate{Access: storage, entered: make(chan struct{}), released: make(chan struct{})}
	mountpoint := filepath.Join(work, "mnt")
	if err := os.Mkdir(mountpoint, 0o700); err != nil {
		t.Fatal(err)
	}
	server, err := Mount(gate, mountpoint, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stopMmapServer(server, mountpoint); err != nil {
			t.Error(err)
			if errors.Is(err, errMmapServerNotJoined) {
				storage, raw = nil, nil
			}
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), mmapFixtureBudget(t, 5*time.Second))
	defer cancel()
	enteredReader, enteredWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer enteredReader.Close()
	defer enteredWriter.Close()
	releasedReader, releasedWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer releasedReader.Close()
	defer releasedWriter.Close()
	stopPipes := context.AfterFunc(ctx, func() {
		_ = enteredWriter.Close()
		_ = releasedReader.Close()
	})
	defer stopPipes()
	coordinated := make(chan error, 1)
	go func() {
		select {
		case <-gate.entered:
		case <-ctx.Done():
			coordinated <- ctx.Err()
			return
		}
		if _, err := enteredWriter.Write([]byte{1}); err != nil {
			coordinated <- err
			return
		}
		var signal [1]byte
		if _, err := io.ReadFull(releasedReader, signal[:]); err != nil {
			coordinated <- err
			return
		}
		close(gate.released)
		coordinated <- nil
	}()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMountedCreateReadAfterWrite$", "-test.timeout=0")
	command.Env = append(os.Environ(), createDIOClientMount+"="+mountpoint, createDIOClientOrder+"="+order)
	command.ExtraFiles = []*os.File{enteredReader, releasedWriter}
	command.WaitDelay = time.Second
	command.Cancel = func() error { return errors.Join(forceUnmountMmap(mountpoint), command.Process.Kill()) }
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("created reader client: %v\n%s", errors.Join(err, ctx.Err(), forceUnmountMmap(mountpoint)), output)
	}
	if err := <-coordinated; err != nil {
		t.Fatal(err)
	}
}

func testCreateReadAfterWriteClient(t *testing.T, mountpoint, order string) {
	t.Helper()
	path := filepath.Join(mountpoint, "reader-created")
	var reader, writer *os.File
	defer func() {
		if reader != nil {
			_ = reader.Close()
		}
		if writer != nil {
			_ = writer.Close()
		}
	}()
	var err error
	if order == "reader-first" {
		// Retain the original Create FD, as the reader may do in generic/209.
		reader, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDONLY, 0o600)
		if err == nil {
			writer, err = os.OpenFile(path, os.O_RDWR|unix.O_DIRECT, 0)
		}
	} else if order == "writer-first" {
		writer, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR|unix.O_DIRECT, 0o600)
		if err == nil {
			reader, err = os.Open(path)
		}
	} else {
		t.Fatalf("unknown creation order %q", order)
	}
	if err != nil {
		t.Fatal(err)
	}
	const size = 2 * 4096
	if err := writer.Truncate(size); err != nil {
		t.Fatal(err)
	}
	// An anonymous page-aligned source avoids depending on source faults in a
	// mapping of this same inode. Keep it alive until the write has returned.
	want, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(want)
	for i := range want {
		want[i] = 'B'
	}
	written := make(chan error, 1)
	go func() {
		n, err := writer.WriteAt(want, 0)
		if err == nil && n != size {
			err = io.ErrShortWrite
		}
		written <- err
	}()
	entered := os.NewFile(3, "write-entered")
	defer entered.Close()
	released := os.NewFile(4, "write-release")
	defer released.Close()
	var signal [1]byte
	if _, err := io.ReadFull(entered, signal[:]); err != nil {
		t.Fatalf("wait for in-flight write: %v", err)
	}
	// Linux has already performed direct-write pre-invalidation. Fill old zero
	// pages while the FUSE WRITE is held before touching the shared core. This
	// deterministically exercises a concurrent cache-fill/write window, without
	// holding a READ response or any core lock across the write. It is a read
	// ordering regression, not a reproducer of every kernel readahead race.
	got := make([]byte, size)
	if n, err := reader.ReadAt(got, 0); n != size || err != nil || !bytes.Equal(got, make([]byte, size)) {
		t.Fatalf("prime zero pages during write: n=%d err=%v", n, err)
	}
	if _, err := released.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil {
		t.Fatalf("write ACK: %v", err)
	}
	if n, err := reader.ReadAt(got, 0); n != size || err != nil || !bytes.Equal(got, want) {
		t.Fatalf("created reader returned stale bytes after reopened writer ACK: n=%d err=%v equal=%v", n, err, bytes.Equal(got, want))
	}
}

type createWriteGate struct {
	core.Access
	entered, released chan struct{}
}

func (a *createWriteGate) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	file, err := a.Access.OpenData(ctx, inode)
	if err != nil {
		return nil, err
	}
	return &createWriteGateFile{DataFile: file, gate: a}, nil
}

type createWriteGateFile struct {
	core.DataFile
	gate *createWriteGate
}

func (f *createWriteGateFile) WriteAt(ctx context.Context, data []byte, offset int64) (int, error) {
	close(f.gate.entered)
	select {
	case <-f.gate.released:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	return f.DataFile.WriteAt(ctx, data, offset)
}
