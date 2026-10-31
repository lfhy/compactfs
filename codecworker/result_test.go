//go:build linux

package codecworker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codecworker"
	"golang.org/x/sys/unix"
)

type importRecorder struct {
	*backend.Local
	info os.FileInfo
	name string
}

func (b *importRecorder) ImportFile(ctx context.Context, key string, file *os.File, size int64) error {
	b.info, _ = file.Stat()
	b.name = file.Name()
	return b.Local.ImportFile(ctx, key, file, size)
}

func TestFileResultRoundTripImportAndCleanup(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	for _, name := range []string{"gzip", "zstd", "raw"} {
		t.Run(name, func(t *testing.T) {
			input := bytes.Repeat([]byte("encoded output shares a file, not socket bytes\n"), 8192)
			source := immutableFile(t, input)
			_, _ = source.Seek(17, io.SeekStart)
			local, err := backend.NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			objects := &importRecorder{Local: local}
			store := &chunk.Store{Backend: objects, Codec: client.Codec(name), SkipWriteCache: true}
			ref, err := store.PutFile(context.Background(), source)
			if err != nil {
				t.Fatal(err)
			}
			key, _ := chunk.Key(ref.Hash)
			published, err := os.Stat(filepath.Join(local.Root, filepath.FromSlash(key)))
			if err != nil || !os.SameFile(objects.info, published) {
				t.Fatalf("encoded file was copied instead of imported: %v", err)
			}
			if name != "raw" {
				if _, err := os.Stat(objects.name); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("private encoded output leaked: %v", err)
				}
			}
			var decoded bytes.Buffer
			if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
				t.Fatalf("imported file round trip: %v", err)
			}
			if offset, err := source.Seek(0, io.SeekCurrent); err != nil || offset != 17 {
				t.Fatalf("input ownership/offset changed: %d %v", offset, err)
			}
			if files, _ := filepath.Glob(filepath.Join(filepath.Dir(source.Name()), ".codec-output-*")); len(files) != 0 {
				t.Fatalf("temporary output leaked: %v", files)
			}
			if metrics := store.Metrics(); metrics.EncodeBufferAllocations != 0 || metrics.BackendImportOps != 1 {
				t.Fatalf("file result allocated a chunk output buffer: %+v", metrics)
			}
		})
	}
	status := client.Codec("gzip").(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
	if status.FileOutputRequests != 3 || status.FileOutputBytes == 0 {
		t.Fatalf("output file counters: %+v", status)
	}
}

func TestFileResultReadOnlyAndStreamingBackend(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	input := bytes.Repeat([]byte("result ownership and byte backend\n"), 4096)
	source := immutableFile(t, input)
	remote := client.Codec("gzip")
	result, err := remote.(codec.FileResultEncoder).EncodeFileResult(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := result.File.WriteAt([]byte("x"), 0); err == nil {
		t.Fatal("result still has writable ownership")
	}
	name := result.File.Name()
	if err := result.Close(); err != nil {
		t.Fatal(err)
	}
	if err := result.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("result Close did not unlink: %v", err)
	}
	store := &chunk.Store{Backend: backend.NewMemory(), Codec: remote}
	ref, err := store.PutFile(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	var decoded bytes.Buffer
	if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
		t.Fatalf("streaming backend: %v", err)
	}
}

func TestFileResultRetryUsesIndependentOutputInodes(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	oldOutputs := make(chan *os.File, 1)
	var attempts atomic.Int64
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/encode-file" && attempts.Add(1) == 1 {
			connection, _, _ := w.(http.Hijacker).Hijack()
			defer connection.Close()
			_, _ = fmt.Fprint(connection, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: compactfs-files-v1\r\n\r\n")
			data, oob := make([]byte, 1), make([]byte, unix.CmsgSpace(8))
			_, n, _, _, err := connection.(*net.UnixConn).ReadMsgUnix(data, oob)
			if err != nil {
				t.Error(err)
				return
			}
			messages, err := unix.ParseSocketControlMessage(oob[:n])
			if err != nil {
				t.Error(err)
				return
			}
			fds, err := unix.ParseUnixRights(&messages[0])
			if err != nil || len(fds) != 2 {
				t.Errorf("file pair: %v %v", fds, err)
				return
			}
			_ = unix.Close(fds[0])
			oldOutputs <- os.NewFile(uintptr(fds[1]), "disconnected-output")
			return
		}
		server.ServeHTTP(w, r)
	}))
	client := connect(t, socket)
	input := bytes.Repeat([]byte("new attempts must never reuse a writable inode\n"), 4096)
	source := immutableFile(t, input)
	remote := client.Codec("gzip")
	result, err := remote.(codec.FileResultEncoder).EncodeFileResult(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	old := <-oldOutputs
	defer old.Close()
	_, _ = old.WriteAt(bytes.Repeat([]byte("stale worker output"), 100), 0)
	var decoded bytes.Buffer
	if err := remote.Decode(context.Background(), result.File, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
		t.Fatalf("disconnected writer corrupted published result: %v", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("file retry attempts: %d", attempts.Load())
	}
}

func TestFileResultCancellationCleansPrivateOutput(t *testing.T) {
	gzip, _ := codec.NewGzip(1)
	algorithm := &cancelledFileCodec{Codec: gzip, entered: make(chan struct{}), finished: make(chan struct{})}
	server, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: map[string]codec.Codec{"gzip": algorithm}})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	source := immutableFile(t, []byte("cancel output file"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		result, err := client.Codec("gzip").(codec.FileResultEncoder).EncodeFileResult(ctx, source)
		if result != nil {
			_ = result.Close()
		}
		done <- err
	}()
	select {
	case <-algorithm.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not enter")
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("result ignored cancellation: %v", err)
	}
	select {
	case <-algorithm.finished:
	case <-time.After(time.Second):
		t.Fatal("worker did not release input/output")
	}
	if files, _ := filepath.Glob(filepath.Join(filepath.Dir(source.Name()), ".codec-output-*")); len(files) != 0 {
		t.Fatalf("cancelled outputs leaked: %v", files)
	}
}
