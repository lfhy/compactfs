package files

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// heldDirectPUTReplies lets the real Data handlers accept RF3 PUTs while the
// client waits for their responses. Two complete windows reaching the barrier
// proves that a single File handle did not serialize them in writeMu.
type heldDirectPUTReplies struct {
	base    http.RoundTripper
	seen    atomic.Int32
	ready   chan struct{}
	release chan struct{}
	once    sync.Once
}

func (h *heldDirectPUTReplies) RoundTrip(r *http.Request) (*http.Response, error) {
	response, err := h.base.RoundTrip(r)
	if err != nil || r.Method != http.MethodPut {
		return response, err
	}
	if h.seen.Add(1) >= 6 {
		h.once.Do(func() { close(h.ready) })
	}
	select {
	case <-h.release:
		return response, nil
	case <-r.Context().Done():
		if response != nil && response.Body != nil {
			_ = response.Body.Close()
		}
		return nil, r.Context().Err()
	}
}

func TestDirectRawFirstAlignedWindowsOverlapOnOneFile(t *testing.T) {
	worker := &recordingCompactor{}
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Compactor = worker
	}, "gzip")
	file := publishCommitFile(t, f.client, "parallel-raw-windows")
	chunkSize := f.client.ChunkSize()
	if err := file.Truncate(context.Background(), int64(2*chunkSize)); err != nil {
		t.Fatal(err)
	}
	if !file.canParallelRawWrite(make([]byte, chunkSize), 0) {
		t.Fatal("raw-first session did not admit aligned window concurrency")
	}

	base := f.client.http.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	hold := &heldDirectPUTReplies{base: base, ready: make(chan struct{}), release: make(chan struct{})}
	f.client.http.Transport = hold

	makeBody := func(pattern string) []byte {
		body := make([]byte, chunkSize)
		for i := range body {
			body[i] = pattern[i%len(pattern)]
		}
		return body
	}
	firstBody := makeBody("first window ")
	secondBody := makeBody("second window")
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for index, body := range [][]byte{firstBody, secondBody} {
		wg.Add(1)
		go func(index int, body []byte) {
			defer wg.Done()
			<-start
			off := int64(index * chunkSize)
			n, err := file.WriteAt(context.Background(), body, off)
			if err == nil && n != len(body) {
				err = io.ErrShortWrite
			}
			results <- err
		}(index, body)
	}
	close(start)
	select {
	case <-hold.ready:
	case <-time.After(5 * time.Second):
		close(hold.release)
		wg.Wait()
		t.Fatalf("only %d RF3 PUTs reached the barrier; aligned windows were serialized", hold.seen.Load())
	}
	close(hold.release)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}

	got := make([]byte, chunkSize)
	if n, err := file.ReadAt(context.Background(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, firstBody) {
		t.Fatalf("first window readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, firstBody))
	}
	if n, err := file.ReadAt(context.Background(), got, int64(chunkSize)); err != nil || n != len(got) || !bytes.Equal(got, secondBody) {
		t.Fatalf("second window readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, secondBody))
	}
}

func TestDirectRawFirstSingleWritePipelinesAlignedWindows(t *testing.T) {
	worker := &recordingCompactor{}
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Compactor = worker
	}, "gzip")
	file := publishCommitFile(t, f.client, "pipeline-raw-windows")
	chunkSize := f.client.ChunkSize()
	if err := file.Truncate(context.Background(), int64(2*chunkSize)); err != nil {
		t.Fatal(err)
	}
	base := f.client.http.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	hold := &heldDirectPUTReplies{base: base, ready: make(chan struct{}), release: make(chan struct{})}
	f.client.http.Transport = hold
	body := make([]byte, 2*chunkSize)
	for i := range body {
		body[i] = byte(i/chunkSize + 7)
	}
	writeDone := make(chan error, 1)
	go func() {
		n, err := file.WriteAt(context.Background(), body, 0)
		if err == nil && n != len(body) {
			err = io.ErrShortWrite
		}
		writeDone <- err
	}()
	select {
	case <-hold.ready:
	case <-time.After(5 * time.Second):
		close(hold.release)
		<-writeDone
		t.Fatalf("only %d RF3 PUTs reached the barrier; one WriteAt was serialized", hold.seen.Load())
	}
	close(hold.release)
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(body))
	if n, err := file.ReadAt(context.Background(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, body) {
		t.Fatalf("pipelined readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, body))
	}
}

func TestDirectRawFirstEOFExtensionStaysScalar(t *testing.T) {
	f := newDirectFixtureConfigured(t, false, func(cfg *ServerConfig) {
		cfg.Compactor = &recordingCompactor{}
	}, "gzip")
	file := publishCommitFile(t, f.client, "serial-raw-extension")
	chunkSize := f.client.ChunkSize()
	body := bytes.Repeat([]byte{'E'}, 2*chunkSize)
	if file.canPipelineRawWrite(context.Background(), body, 0) {
		t.Fatal("EOF-extending write was admitted to the in-EOF pipeline")
	}
	if n, err := file.WriteAt(context.Background(), body, 0); err != nil || n != len(body) {
		t.Fatalf("serial EOF extension: n=%d err=%v", n, err)
	}
	got := make([]byte, len(body))
	if n, err := file.ReadAt(context.Background(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, body) {
		t.Fatalf("serial extension readback n=%d err=%v equal=%t", n, err, bytes.Equal(got, body))
	}
}
