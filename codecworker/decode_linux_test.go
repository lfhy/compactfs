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
	"github.com/lfhy/compactfs/cache"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codecworker"
	"golang.org/x/sys/unix"
)

type decodeSink func([]byte) (int, error)

func (f decodeSink) Write(data []byte) (int, error) { return f(data) }

func TestSharedDecodeRetriesWithIndependentInodes(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	oldOutputs := make(chan *os.File, 1)
	var attempts atomic.Int64
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/decode-file" && attempts.Add(1) == 1 {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer connection.Close()
			_ = connection.SetDeadline(time.Now().Add(2 * time.Second))
			_, _ = fmt.Fprint(connection, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: compactfs-files-v1\r\n\r\n")
			data, oob := make([]byte, 1), make([]byte, unix.CmsgSpace(8))
			_, n, _, _, err := connection.(*net.UnixConn).ReadMsgUnix(data, oob)
			if err != nil {
				t.Error(err)
				return
			}
			messages, err := unix.ParseSocketControlMessage(oob[:n])
			if err != nil || len(messages) != 1 {
				t.Errorf("rights: %v %v", messages, err)
				return
			}
			fds, err := unix.ParseUnixRights(&messages[0])
			if err != nil || len(fds) != 2 {
				for _, fd := range fds {
					_ = unix.Close(fd)
				}
				t.Errorf("fds: %v %v", fds, err)
				return
			}
			_ = unix.Close(fds[0])
			oldOutputs <- os.NewFile(uintptr(fds[1]), "old-decode-attempt")
			return
		}
		server.ServeHTTP(w, r)
	}))
	c := connect(t, socket)
	input := bytes.Repeat([]byte("decoded retries must isolate writable output\n"), 4096)
	var encoded bytes.Buffer
	if _, err := algorithms(t)["gzip"].Encode(context.Background(), input, &encoded); err != nil {
		t.Fatal(err)
	}
	source := immutableFile(t, encoded.Bytes())
	var output bytes.Buffer
	err := c.Codec("gzip").(codec.FileDecoder).DecodeFile(context.Background(), source, int64(len(input)), decodeSink(func(data []byte) (int, error) {
		select {
		case old := <-oldOutputs:
			defer old.Close()
			// The current inode has already been sealed. A write succeeding
			// here proves the disconnected attempt owns a different inode.
			if _, err := old.WriteAt([]byte("late old worker"), 0); err != nil {
				t.Errorf("attempt inode was reused: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("missing disconnected output")
		}
		return output.Write(data)
	}))
	if err != nil || !bytes.Equal(output.Bytes(), input) || attempts.Load() != 2 {
		t.Fatalf("retry published wrong output: %v, attempts=%d", err, attempts.Load())
	}
}

func TestSharedDecodeFilesAndEncodedCache(t *testing.T) {
	for _, name := range []string{"gzip", "zstd"} {
		t.Run(name, func(t *testing.T) {
			root := shortDir(t)
			socket := filepath.Join(root, "worker.sock")
			serve(t, socket, newServer(t, 4<<20))
			c := connect(t, socket)
			objects, err := backend.NewLocal(filepath.Join(root, "objects"))
			if err != nil {
				t.Fatal(err)
			}
			local, err := cache.New(filepath.Join(root, "cache"), 8<<20)
			if err != nil {
				t.Fatal(err)
			}
			algorithm := algorithms(t)[name]
			store := &chunk.Store{Backend: objects, Codec: algorithm}
			input := bytes.Repeat([]byte("shared decoded output without socket bodies\n"), 8192)
			ref, err := store.Put(context.Background(), input)
			if err != nil {
				t.Fatal(err)
			}
			store.Codec, store.Decoders, store.Cache = c.Codec(name), map[string]codec.Codec{name: c.Codec(name)}, local
			for attempt := 0; attempt < 2; attempt++ {
				var decoded bytes.Buffer
				if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(decoded.Bytes(), input) {
					t.Fatalf("attempt %d: %v", attempt, err)
				}
			}
			status := store.Codec.(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
			if status.FileDecodeRequests != 2 || status.FileDecodeBytes != 2*int64(len(input)) {
				t.Fatalf("file decode unused: %+v", status)
			}
			m := store.Metrics()
			if m.BackendGetOps != 1 || m.CacheHits != 1 {
				t.Fatalf("encoded cache not used: %+v", m)
			}
		})
	}
}

func TestSharedDecodeRejectsIncompleteResultAndPreservesSourceOffset(t *testing.T) {
	root := shortDir(t)
	socket := filepath.Join(root, "worker.sock")
	serve(t, socket, newServer(t, 4<<20))
	c := connect(t, socket)
	r := c.Codec("gzip").(codec.FileDecoder)
	input := bytes.Repeat([]byte("immutable output\n"), 8192)
	var encoded bytes.Buffer
	if _, err := algorithms(t)["gzip"].Encode(context.Background(), input, &encoded); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "encoded.gz")
	if err := os.WriteFile(path, encoded.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Seek(9, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	var dst bytes.Buffer
	if err := r.DecodeFile(context.Background(), source, int64(len(input)), &dst); err != nil || !bytes.Equal(dst.Bytes(), input) {
		t.Fatalf("decode: %v", err)
	}
	if offset, _ := source.Seek(0, io.SeekCurrent); offset != 9 {
		t.Fatalf("source offset changed: %d", offset)
	}
	dst.Reset()
	if err := r.DecodeFile(context.Background(), source, int64(len(input)+1), &dst); err == nil || dst.Len() != 0 {
		t.Fatalf("invalid size published output: %v %d", err, dst.Len())
	}
	if err := os.WriteFile(path, encoded.Bytes()[:encoded.Len()-4], 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.DecodeFile(context.Background(), source, int64(len(input)), &dst); err == nil || dst.Len() != 0 {
		t.Fatalf("truncated gzip published output: %v %d", err, dst.Len())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.DecodeFile(ctx, source, int64(len(input)), &dst); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled decode: %v", err)
	}
}

type stalledDecode struct {
	codec.Codec
	entered chan struct{}
	exited  chan struct{}
}

func (c *stalledDecode) Decode(ctx context.Context, src io.Reader, dst io.Writer) error {
	close(c.entered)
	<-ctx.Done()
	close(c.exited)
	return ctx.Err()
}

func TestSharedDecodeCancellationReleasesWorker(t *testing.T) {
	root := shortDir(t)
	socket := filepath.Join(root, "worker.sock")
	gzip := algorithms(t)["gzip"]
	blocked := &stalledDecode{Codec: gzip, entered: make(chan struct{}), exited: make(chan struct{})}
	server, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: map[string]codec.Codec{"gzip": blocked}, MaxChunkBytes: 4 << 20})
	if err != nil {
		t.Fatal(err)
	}
	serve(t, socket, server)
	t.Cleanup(func() { _ = server.Close() })
	c := connect(t, socket)
	path := filepath.Join(root, "input")
	if err := os.WriteFile(path, []byte("input"), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.Codec("gzip").(codec.FileDecoder).DecodeFile(ctx, source, 100, io.Discard) }()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("decode did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("decode did not cancel")
	}
	select {
	case <-blocked.exited:
	case <-time.After(time.Second):
		t.Fatal("worker retained cancelled decoder")
	}
}
