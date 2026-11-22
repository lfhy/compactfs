//go:build ignore

// The weighted-cluster regression launches this helper as an independent
// writer. It parks the first real Data PUT, records the inode and upload
// identity, and then either succeeds or requires a stale/expected failure after
// the owner resumes it.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/option"
)

type ready struct {
	Inode   uint64 `json:"inode"`
	Offset  int64  `json:"offset"`
	Bytes   int    `json:"bytes"`
	Payload string `json:"payload_blake2b"`
}

type result struct {
	Inode   uint64 `json:"inode"`
	Offset  int64  `json:"offset"`
	Bytes   int    `json:"bytes"`
	Outcome string `json:"outcome"`
	Error   string `json:"error,omitempty"`
}

type uploadBarrier struct {
	http.RoundTripper
	directory string
	marker    string
	resume    string
	mu        sync.Mutex
	inode     uint64
	offset    int64
	bytes     int
	payload   string
	once      sync.Once
	err       error
}

func (b *uploadBarrier) setPlan(inode uint64, offset int64, size int, payload string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inode, b.offset, b.bytes, b.payload = inode, offset, size, payload
}

func (b *uploadBarrier) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPut || !strings.Contains(req.URL.Path, "/v1/data/") {
		return b.RoundTripper.RoundTrip(req)
	}
	b.once.Do(func() {
		b.mu.Lock()
		value := ready{Inode: b.inode, Offset: b.offset, Bytes: b.bytes, Payload: b.payload}
		b.mu.Unlock()
		encoded, err := json.Marshal(value)
		if err != nil {
			b.err = err
			return
		}
		b.err = os.WriteFile(filepath.Join(b.directory, b.marker), encoded, 0o600)
		if b.err == nil {
			b.err = waitFile(req.Context(), filepath.Join(b.directory, b.resume))
		}
	})
	if b.err != nil {
		return nil, b.err
	}
	return b.RoundTripper.RoundTrip(req)
}

func waitFile(ctx context.Context, path string) error {
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

func run() (runErr error) {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "client credentials file")
	directory := flag.String("barrier", "", "test coordination directory")
	name := flag.String("path", "", "existing file under the namespace root")
	payloadPath := flag.String("payload", "", "replacement window bytes")
	offset := flag.Int64("offset", 0, "write offset")
	route := flag.String("route", "proxy", "direct or proxy")
	expect := flag.String("expect", "success", "success, stale or error")
	marker := flag.String("marker", "writer-put", "ready marker filename")
	resume := flag.String("resume", "writer-resume", "resume marker filename")
	resultPath := flag.String("result", "", "JSON result path")
	flag.Parse()
	if *server == "" || *credentials == "" || *directory == "" || *name == "" || *payloadPath == "" || *offset < 0 || *resultPath == "" {
		return errors.New("invalid delayed writer arguments")
	}
	if *expect != "success" && *expect != "stale" && *expect != "error" {
		return errors.New("expect must be success, stale or error")
	}
	payload, err := os.ReadFile(*payloadPath)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(payload)
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	barrier := &uploadBarrier{RoundTripper: transport, directory: *directory, marker: *marker, resume: *resume}
	storage, err := files.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{
		Server: *server, CredentialsFile: *credentials, DataRoute: *route,
		HTTPClient: &http.Client{Transport: barrier},
	}))
	if err != nil {
		return err
	}
	ignoreCloseErrors := false
	defer func() {
		if ignoreCloseErrors {
			return
		}
		if err := storage.Close(); !ignoreCloseErrors {
			runErr = errors.Join(runErr, err)
		}
	}()
	entry, err := storage.Lookup(ctx, 1, *name)
	if err != nil {
		return err
	}
	barrier.setPlan(entry.Inode, *offset, len(payload), fmt.Sprintf("%x", digest))
	file, err := storage.OpenData(ctx, entry.Inode)
	if err != nil {
		return err
	}
	defer func() {
		if ignoreCloseErrors {
			return
		}
		if err := file.Close(ctx); !ignoreCloseErrors {
			runErr = errors.Join(runErr, err)
		}
	}()
	// Update the barrier's ready record with the authoritative inode before the
	// first PUT reaches it. The runner uses these exact values to find the
	// durable lease instead of selecting a guessed range.
	value, err := json.Marshal(ready{Inode: entry.Inode, Offset: *offset, Bytes: len(payload), Payload: fmt.Sprintf("%x", digest)})
	if err != nil {
		return err
	}
	// The barrier marker is written from the transport, so publish a separate
	// owner record now and let the marker prove the process reached the PUT.
	if err = os.WriteFile(filepath.Join(*directory, "writer-plan.json"), value, 0o600); err != nil {
		return err
	}
	n, writeErr := file.WriteAt(ctx, payload, *offset)
	item := result{Inode: entry.Inode, Offset: *offset, Bytes: n, Outcome: "success"}
	if writeErr != nil {
		item.Error = writeErr.Error()
		switch {
		case errors.Is(writeErr, syscall.ESTALE):
			item.Outcome = "stale"
		default:
			item.Outcome = "error"
		}
	}
	encoded, encodeErr := json.Marshal(item)
	if encodeErr == nil {
		encodeErr = os.WriteFile(*resultPath, encoded, 0o600)
	}
	if encodeErr != nil {
		return encodeErr
	}
	if *expect == "success" && item.Outcome != "success" {
		return errors.Join(errors.New("delayed writer unexpectedly failed"), writeErr)
	}
	if *expect == "stale" && item.Outcome != "stale" {
		return errors.Join(errors.New("delayed writer did not return stale"), writeErr)
	}
	if *expect == "error" && item.Outcome == "success" {
		return errors.New("delayed writer unexpectedly succeeded")
	}
	if item.Outcome != "success" {
		// The caller requested or accepts this failure. Closing a connection that
		// just lost its lease may itself fail; retain that as metadata, not as a
		// second, contradictory test outcome.
		ignoreCloseErrors = true
		return nil
	}
	return writeErr
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
