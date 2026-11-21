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
	"os"
	"path/filepath"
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

func run() (result error) {
	server := flag.String("server", "", "Gateway URL")
	credentials := flag.String("credentials", "", "test credentials file")
	route := flag.String("route", "direct", "Data route")
	adapter := flag.String("adapter", "native", "native or afero")
	barrier := flag.String("barrier", "", "existing test coordination directory")
	worker := flag.Int("worker", -1, "distinct writer index")
	records := flag.Int("records", 6, "writes per process")
	size := flag.Int("size", 256<<10, "record bytes")
	flag.Parse()
	if *server == "" || *credentials == "" || *barrier == "" || *worker < 0 || *worker > 25 || *records < 1 || *records > 1000 || *size < 64 || *size > 4<<20 {
		return errors.New("invalid append workload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	storage, err := files.Open(ctx, option.Config{}, option.WithRemote(option.RemoteConfig{
		Server: *server, CredentialsFile: *credentials, DataRoute: *route,
	}))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, storage.Close()) }()
	var appendRecord func([]byte) (int64, int, error)
	switch *adapter {
	case "native":
		entry, err := storage.Lookup(ctx, 1, "append.log")
		if err != nil {
			return err
		}
		file, err := storage.OpenData(ctx, entry.Inode)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, file.Close(ctx)) }()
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
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := os.Stat(filepath.Join(*barrier, "start")); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return err
			}
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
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
	return json.NewEncoder(os.Stdout).Encode(out)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
