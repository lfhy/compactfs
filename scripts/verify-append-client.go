//go:build ignore

// The gateway regression launches this helper as independent writer processes.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	compactafero "github.com/lfhy/compactfs/export/afero"
	"github.com/lfhy/compactfs/fs/cluster/files"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/option"
)

type receipt struct {
	Worker int   `json:"worker"`
	Record int   `json:"record"`
	Offset int64 `json:"offset"`
	Bytes  int   `json:"bytes"`
}

type uploadBarrier struct {
	http.RoundTripper
	dir    string
	worker int
	once   sync.Once
	err    error
}

func (b *uploadBarrier) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && strings.Contains(req.URL.Path, "/v1/data/") {
		b.once.Do(func() {
			b.err = os.WriteFile(filepath.Join(b.dir, fmt.Sprintf("put-%d", b.worker)), nil, 0600)
			if b.err == nil {
				b.err = waitFile(req.Context(), filepath.Join(b.dir, "upload"))
			}
		})
		if b.err != nil {
			return nil, b.err
		}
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

func run() (result error) {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "test credentials file")
	route := flag.String("route", "direct", "Data route")
	adapter := flag.String("adapter", "native", "native, afero or window")
	barrier := flag.String("barrier", "", "existing test coordination directory")
	worker := flag.Int("worker", -1, "distinct writer index")
	records := flag.Int("records", 6, "writes per process")
	size := flag.Int("size", 256<<10, "record bytes")
	resultPath := flag.String("result", "", "optional JSON result file")
	flag.Parse()
	if *server == "" || *credentials == "" || *barrier == "" || *worker < 0 || *worker > 25 || *records < 1 || *records > 1000 || *size < 64 || *size > 4<<20 {
		return errors.New("invalid append workload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var client *http.Client
	if *adapter == "window" {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.Proxy = nil
		defer transport.CloseIdleConnections()
		client = &http.Client{Transport: &uploadBarrier{RoundTripper: transport, dir: *barrier, worker: *worker}}
	}
	storage, err := files.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{
		Server: *server, CredentialsFile: *credentials, DataRoute: *route, HTTPClient: client,
	}))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.Close()) }()
	var appendRecord func([]byte) (int64, int, error)
	switch *adapter {
	case "native", "window":
		name := "append.log"
		if *adapter == "window" {
			if *records != 1 || *size != storage.ChunkSize() {
				return errors.New("window workload requires one full window")
			}
			name = "windows.bin"
		}
		entry, err := storage.Lookup(ctx, 1, name)
		if err != nil {
			return err
		}
		file, err := storage.OpenData(ctx, entry.Inode)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, file.Close(ctx)) }()
		if *adapter == "window" {
			appendRecord = func(data []byte) (int64, int, error) {
				off := int64(*worker) * int64(*size)
				n, err := file.WriteAt(ctx, data, off)
				return off, n, err
			}
			break
		}
		appender, ok := file.(core.AtomicAppender)
		if !ok {
			return errors.New("remote handle has no append capability")
		}
		appendRecord = func(data []byte) (int64, int, error) { return appender.Append(ctx, data) }
	case "afero":
		view, err := compactafero.New(storage, compactafero.Options{Context: ctx})
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, view.Close()) }()
		file, err := view.OpenFile("append.log", os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, file.Close()) }()
		appendRecord = func(data []byte) (int64, int, error) {
			n, err := file.Write(data)
			if err != nil {
				return 0, n, err
			}
			end, err := file.Seek(0, io.SeekCurrent)
			return end - int64(n), n, err
		}
	default:
		return errors.New("unknown append adapter")
	}
	if err := os.WriteFile(filepath.Join(*barrier, fmt.Sprintf("ready-%d", *worker)), nil, 0600); err != nil {
		return err
	}
	if err := waitFile(ctx, filepath.Join(*barrier, "start")); err != nil {
		return err
	}
	out := make([]receipt, 0, *records)
	for i := 0; i < *records; i++ {
		record := bytes.Repeat([]byte{'A' + byte(*worker)}, *size)
		copy(record, fmt.Sprintf("[%d:%d]", *worker, i))
		offset, n, err := appendRecord(record)
		if err != nil || n != len(record) {
			return fmt.Errorf("record %d: wrote %d/%d: %w", i, n, len(record), errors.Join(err, io.ErrShortWrite))
		}
		out = append(out, receipt{*worker, i, offset, n})
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if *resultPath != "" {
		if err := os.WriteFile(*resultPath, append(encoded, '\n'), 0600); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintln(os.Stdout, string(encoded))
	return err
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
