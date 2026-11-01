package codecworker_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/backend"
	"github.com/lfhy/compactfs/chunk"
	"github.com/lfhy/compactfs/cmd"
	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/codecworker"
)

func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cfs-worker-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func algorithms(t *testing.T) map[string]codec.Codec {
	t.Helper()
	gzip, err := codec.NewGzip(1)
	if err != nil {
		t.Fatal(err)
	}
	zstd, err := codec.NewZstd(1)
	if err != nil {
		t.Fatal(err)
	}
	return map[string]codec.Codec{"gzip": gzip, "lz4": codec.LZ4{}, "zstd": zstd, "minlz": &codec.MinLZ{}, "raw": codec.Raw{},
		"fpga-gzip": codec.Fallback{Primary: &codec.FPGA{}, Fallback: gzip}}
}

func serve(t *testing.T, socket string, handler http.Handler) func() {
	t.Helper()
	listener, err := codecworker.ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	close := func() { _ = server.Close(); _ = listener.Close() }
	t.Cleanup(close)
	return close
}

func newServer(t *testing.T, maximum int64) *codecworker.Server {
	t.Helper()
	s, err := codecworker.NewServer(codecworker.ServerOptions{Codecs: algorithms(t), MaxChunkBytes: maximum})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func connect(t *testing.T, socket string) *codecworker.Client {
	t.Helper()
	c := codecworker.NewClient(socket, 3*time.Second)
	t.Cleanup(func() { _ = c.Close() })
	if _, err := c.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestWorkerRoundTripsAndRawFallback(t *testing.T) {
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, newServer(t, 1<<20))
	c := connect(t, socket)
	input := bytes.Repeat([]byte("compactfs independent algorithm worker\n"), 4096)
	for _, name := range []string{"gzip", "lz4", "zstd", "minlz", "fpga-gzip"} {
		var compressed, decoded bytes.Buffer
		stats, err := c.Codec(name).Encode(context.Background(), input, &compressed)
		if err != nil {
			t.Fatal(name, err)
		}
		want := name
		if name == "fpga-gzip" {
			want = "gzip"
		}
		if stats.Name != want {
			t.Fatalf("actual encoding %s = %s, want %s", name, stats.Name, want)
		}
		if err := c.Codec(stats.Name).Decode(context.Background(), &compressed, &decoded); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(decoded.Bytes(), input) {
			t.Fatal("remote round trip mismatch", name)
		}
	}
	random := make([]byte, 64<<10)
	if _, err := rand.Read(random); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	stats, err := c.Codec("gzip").Encode(context.Background(), random, &output)
	if err != nil || stats.Name != "raw" || !bytes.Equal(output.Bytes(), random) {
		t.Fatalf("raw fallback: %+v %v", stats, err)
	}
}

func TestWorkerRestartAndHistoricalDecoder(t *testing.T) {
	socket := filepath.Join(shortDir(t), "worker.sock")
	closeOld := serve(t, socket, newServer(t, 1<<20))
	c := connect(t, socket)
	objects := backend.NewMemory()
	store := &chunk.Store{Backend: objects, Codec: c.Codec("gzip"), Decoders: map[string]codec.Codec{"gzip": c.Codec("gzip"), "zstd": c.Codec("zstd")}}
	input := bytes.Repeat([]byte("preserve stored encoding across upgrades"), 1000)
	ref, err := store.Put(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	closeOld()
	done := make(chan error, 1)
	go func() {
		var out bytes.Buffer
		_, err := c.Codec("zstd").Encode(context.Background(), input, &out)
		done <- err
	}()
	time.Sleep(80 * time.Millisecond)
	serve(t, socket, newServer(t, 1<<20))
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	store.Codec = c.Codec("zstd")
	var decoded bytes.Buffer
	if err := store.Get(context.Background(), ref, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.Bytes(), input) || ref.Codec != "gzip" {
		t.Fatal("historical chunk changed encoding or data")
	}
}

func TestTruncatedResponseRetriesWithoutPublishingPartialOutput(t *testing.T) {
	socket := filepath.Join(shortDir(t), "worker.sock")
	server := newServer(t, 1<<20)
	var calls atomic.Int64
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/encode" && calls.Add(1) == 1 {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("X-Compactfs-Protocol", "1")
			w.Header().Set("Content-Length", "1000")
			_, _ = w.Write([]byte("uncommitted partial output"))
			return
		}
		server.ServeHTTP(w, r)
	}))
	c := connect(t, socket)
	input := bytes.Repeat([]byte("transaction retry boundary"), 1000)
	var encoded, decoded bytes.Buffer
	if _, err := c.Codec("gzip").Encode(context.Background(), input, &encoded); err != nil {
		t.Fatal(err)
	}
	if err := c.Codec("gzip").Decode(context.Background(), &encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, decoded.Bytes()) || calls.Load() != 2 {
		t.Fatal("partial response escaped retry buffer")
	}
}

func TestOutputLimitAndCancellation(t *testing.T) {
	socket := filepath.Join(shortDir(t), "worker.sock")
	closeServer := serve(t, socket, newServer(t, 1024))
	c := connect(t, socket)
	input := bytes.Repeat([]byte("a"), 8192)
	gzip, _ := codec.NewGzip(1)
	var encoded bytes.Buffer
	if _, err := gzip.Encode(context.Background(), input, &encoded); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	output.WriteString("existing")
	if err := c.Codec("gzip").Decode(context.Background(), &encoded, &output); err == nil {
		t.Fatal("oversized decode accepted")
	}
	if output.String() != "existing" {
		t.Fatal("failed decode published partial bytes")
	}
	closeServer()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.Codec("gzip").Encode(ctx, []byte("offline"), &output); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("offline cancellation = %v", err)
	}
}

func TestIncompatibleProtocolFailsImmediately(t *testing.T) {
	socket := filepath.Join(shortDir(t), "worker.sock")
	serve(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Compactfs-Protocol", "2")
		_, _ = w.Write([]byte(`{"protocol":2}`))
	}))
	client := codecworker.NewClient(socket, time.Second)
	defer client.Close()
	if _, err := client.Connect(context.Background()); err == nil {
		t.Fatal("incompatible protocol accepted")
	}
}

func TestCodecWorkerHelper(t *testing.T) {
	if os.Getenv("COMPACTFS_WORKER_TEST_HELPER") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			if err := cmd.Main(os.Args[i+1:]); err != nil {
				_, _ = os.Stderr.WriteString(err.Error())
				os.Exit(2)
			}
			os.Exit(0)
		}
	}
	os.Exit(3)
}

func TestSupervisedProcessRestartsAfterKill(t *testing.T) {
	dir := shortDir(t)
	helper := filepath.Join(dir, "worker-helper")
	if err := os.WriteFile(helper, []byte(`#!/bin/sh
exec "$COMPACTFS_WORKER_TEST_BINARY" -test.run=TestCodecWorkerHelper -- "$@"
`), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("COMPACTFS_WORKER_TEST_HELPER", "1")
	t.Setenv("COMPACTFS_WORKER_TEST_BINARY", os.Args[0])
	p, err := codecworker.StartProcess(codecworker.ProcessOptions{Binary: helper,
		Config: []byte("[worker]\ncheck = 'entropy'\nsample_size = '64KiB'\n"), Log: os.Stderr})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	configPath := filepath.Join(filepath.Dir(p.Socket), "config.toml")
	if config, err := os.Stat(configPath); err != nil || config.Mode().Perm() != 0o600 {
		t.Fatalf("worker config permissions: %v %v", config, err)
	}
	c := connect(t, p.Socket)
	info, err := c.Connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if info.Prediction == nil || info.Prediction.Mode != "entropy" || info.Prediction.SampleBytes != 64<<10 {
		t.Fatalf("private worker configuration was not applied: %+v", info)
	}
	if err := syscall.Kill(info.PID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("supervisor restores worker without unmount"), 1000)
	var compressed, decoded bytes.Buffer
	if _, err := c.Codec("gzip").Encode(context.Background(), input, &compressed); err != nil {
		t.Fatal(err)
	}
	if err := c.Codec("gzip").Decode(context.Background(), &compressed, &decoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(input, decoded.Bytes()) {
		t.Fatal("restarted process changed chunk data")
	}
	newInfo, err := c.Connect(context.Background())
	if err != nil || newInfo.PID == info.PID {
		t.Fatalf("worker did not restart: %+v %v", newInfo, err)
	}
	if newInfo.Prediction == nil || newInfo.Prediction.Mode != "entropy" {
		t.Fatal("worker restart lost its private configuration")
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(configPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("private configuration survived close: %v", err)
	}
	if err := syscall.Kill(newInfo.PID, 0); !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("worker survived parent close: %v", err)
	}
}

func TestListenDoesNotReplaceFilesOrLiveWorkers(t *testing.T) {
	dir := shortDir(t)
	path := filepath.Join(dir, "regular")
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := codecworker.ListenUnix(path); err == nil {
		t.Fatal("replaced regular file")
	}
	socket := filepath.Join(dir, "live.sock")
	listener, err := codecworker.ListenUnix(socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := codecworker.ListenUnix(socket); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("live listener replacement: %v", err)
	}
}

func TestDeviceLeaseHasOnlyOneOwner(t *testing.T) {
	device := filepath.Join(shortDir(t), "test-device")
	if err := os.WriteFile(device, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	first, second := &codecworker.DeviceLock{}, &codecworker.DeviceLock{}
	defer first.Close()
	defer second.Close()
	if err := first.Acquire(device); err != nil {
		t.Fatal(err)
	}
	if err := second.Acquire(device); !errors.Is(err, codec.ErrUnavailable) {
		t.Fatalf("second owner = %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := second.Acquire(device); err != nil {
		t.Fatalf("released card still owned: %v", err)
	}
}
