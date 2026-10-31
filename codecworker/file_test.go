//go:build linux

package codecworker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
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
)

func immutableFile(t *testing.T, data []byte) *os.File {
	t.Helper()
	path := filepath.Join(t.TempDir(), "immutable")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file
}

func TestFileEncodingPreservesBytesOffsetAndUnlinkedInput(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	input := bytes.Repeat([]byte("shared immutable worker input\n"), 8192)
	file := immutableFile(t, input)
	if _, err := file.Seek(17, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(file.Name()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"gzip", "zstd", "raw"} {
		t.Run(name, func(t *testing.T) {
			remote := client.Codec(name)
			var encoded, decoded bytes.Buffer
			stats, err := remote.(codec.FileEncoder).EncodeFile(context.Background(), file, &encoded)
			if err != nil || stats.RawSize != int64(len(input)) {
				t.Fatalf("file encoding: %+v %v", stats, err)
			}
			if name == "raw" {
				if encoded.Len() != 0 || stats.StoredSize != int64(len(input)) {
					t.Fatalf("raw input was copied back from the worker: %+v bytes=%d", stats, encoded.Len())
				}
			} else if err := remote.Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(input, decoded.Bytes()) {
				t.Fatalf("file round trip: %v", err)
			}
			if off, err := file.Seek(0, io.SeekCurrent); err != nil || off != 17 {
				t.Fatalf("shared file offset or ownership changed: %d %v", off, err)
			}
		})
	}
	status := client.Codec("gzip").(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
	if status.FileRequests != 3 || status.FileBytes != int64(3*len(input)) || status.FileFallbacks != 0 {
		t.Fatalf("file transport counters: %+v", status)
	}
}

func TestFilePredictionSkipImportsOriginalWithoutEncodedCopy(t *testing.T) {
	predictor, err := codec.NewPredictor(codec.DefaultPredictionOptions())
	if err != nil {
		t.Fatal(err)
	}
	server, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: algorithms(t), Predictor: predictor})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	input := make([]byte, 4<<20)
	_, _ = rand.New(rand.NewSource(20261101)).Read(input)
	file := immutableFile(t, input)
	objects, err := backend.NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	store := &chunk.Store{Backend: objects, Codec: client.Codec("gzip")}
	ref, err := store.PutFileWithHash(context.Background(), file, chunk.Hash(input))
	if err != nil || ref.Codec != "raw" || ref.StoredSize != int64(len(input)) {
		t.Fatalf("predicted raw representation: %+v %v", ref, err)
	}
	key, _ := chunk.Key(ref.Hash)
	a, _ := file.Stat()
	b, err := os.Stat(filepath.Join(objects.Root, filepath.FromSlash(key)))
	if err != nil || !os.SameFile(a, b) {
		t.Fatalf("file marker did not import the original immutable inode: %v", err)
	}
	metrics := store.Metrics()
	status := client.Codec("gzip").(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
	if metrics.BackendImportOps != 1 || status.FileRequests != 1 || status.Prediction.SkippedChunks != 1 || status.CPUFallbacks != 0 {
		t.Fatalf("raw file encoding metrics: %+v %+v", metrics, status)
	}
}

func TestFileTransportFallsBackWhenCapabilityIsDisabled(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	var fileRoutes atomic.Int64
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/info" {
			w.Header().Set("X-Compactfs-Protocol", "1")
			_ = json.NewEncoder(w).Encode(codecworker.Info{Protocol: codecworker.ProtocolVersion, MaxChunkBytes: 4 << 20})
			return
		}
		if r.URL.Path == "/v1/encode-file" {
			fileRoutes.Add(1)
		}
		server.ServeHTTP(w, r)
	}))
	client := connect(t, socket)
	input := bytes.Repeat([]byte("HTTP byte transport remains available\n"), 1000)
	objects := backend.NewMemory()
	store := &chunk.Store{Backend: objects, Codec: client.Codec("gzip")}
	ref, err := store.PutFile(context.Background(), immutableFile(t, input))
	if err != nil {
		t.Fatal(err)
	}
	var decoded bytes.Buffer
	if err := store.Get(context.Background(), ref, &decoded); err != nil || !bytes.Equal(input, decoded.Bytes()) {
		t.Fatalf("byte transport fallback: %v", err)
	}
	status := client.Codec("gzip").(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
	if fileRoutes.Load() != 0 || status.FileRequests != 0 || status.FileFallbacks != 1 {
		t.Fatalf("capability fallback was not honored: %+v", status)
	}
}

func TestFileTransportRetriesDisconnectedHandshake(t *testing.T) {
	server := newServer(t, 4<<20)
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	var attempts atomic.Int64
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/encode-file" && attempts.Add(1) == 1 {
			connection, _, _ := w.(http.Hijacker).Hijack()
			_ = connection.Close()
			return
		}
		server.ServeHTTP(w, r)
	}))
	client := connect(t, socket)
	input := bytes.Repeat([]byte("retry the complete immutable input\n"), 1000)
	file := immutableFile(t, input)
	var encoded, decoded bytes.Buffer
	remote := client.Codec("gzip")
	if _, err := remote.(codec.FileEncoder).EncodeFile(context.Background(), file, &encoded); err != nil {
		t.Fatal(err)
	}
	if err := remote.Decode(context.Background(), &encoded, &decoded); err != nil || !bytes.Equal(input, decoded.Bytes()) {
		t.Fatalf("file retry duplicated or lost output: %v", err)
	}
	status := remote.(interface{ WorkerStatus() codec.WorkerStatus }).WorkerStatus()
	if attempts.Load() != 2 || status.Retries != 1 || status.FileRequests != 1 {
		t.Fatalf("file retry metrics: attempts=%d %+v", attempts.Load(), status)
	}
}

type cancelledFileCodec struct {
	codec.Codec
	entered  chan struct{}
	finished chan struct{}
}

func (c *cancelledFileCodec) Encode(ctx context.Context, _ []byte, _ io.Writer) (codec.Stats, error) {
	close(c.entered)
	<-ctx.Done()
	if c.finished != nil {
		close(c.finished)
	}
	return codec.Stats{}, ctx.Err()
}

func TestFileCancellationReleasesWorkerCapacity(t *testing.T) {
	gzip, _ := codec.NewGzip(1)
	algorithm := &cancelledFileCodec{Codec: gzip, entered: make(chan struct{}), finished: make(chan struct{})}
	server, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: map[string]codec.Codec{"gzip": algorithm}, Timeout: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	file := immutableFile(t, []byte("cancel without waiting for the worker timeout"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Codec("gzip").(codec.FileEncoder).EncodeFile(ctx, file, io.Discard)
		done <- err
	}()
	select {
	case <-algorithm.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("file codec never entered")
	}
	cancel()
	select {
	case <-algorithm.finished:
	case <-time.After(time.Second):
		t.Fatal("disconnected client kept worker capacity")
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("request ignored cancellation: %v", err)
	}
}

func TestServerCloseCancelsHijackedFileRequests(t *testing.T) {
	gzip, _ := codec.NewGzip(1)
	algorithm := &cancelledFileCodec{Codec: gzip, entered: make(chan struct{})}
	server, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: map[string]codec.Codec{"gzip": algorithm}})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, server)
	client := connect(t, socket)
	file := immutableFile(t, []byte("cancel this request"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := client.Codec("gzip").(codec.FileEncoder).EncodeFile(ctx, file, io.Discard)
		done <- err
	}()
	select {
	case <-algorithm.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("file codec never entered")
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("file request did not honor cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("hijacked file request survived worker close")
	}
}
