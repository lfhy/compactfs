package storage

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/diagnostics"
)

type blockedDiagnosticStorage struct {
	core.Access
	entered  chan struct{}
	canceled chan struct{}
	release  chan struct{}
	finished atomic.Bool
}

func (*blockedDiagnosticStorage) IsRemote() bool            { return false }
func (*blockedDiagnosticStorage) StatsSnapshot() core.Stats { return core.Stats{} }
func (*blockedDiagnosticStorage) Logs(uint64, int, bool, string) core.LogSnapshot {
	return core.LogSnapshot{}
}
func (s *blockedDiagnosticStorage) Sync(ctx context.Context) error {
	close(s.entered)
	<-ctx.Done()
	close(s.canceled)
	<-s.release
	s.finished.Store(true)
	return ctx.Err()
}

func TestExportDrainsDiagnosticSyncBeforeClosingStorage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	source := &blockedDiagnosticStorage{entered: make(chan struct{}), canceled: make(chan struct{}), release: make(chan struct{})}
	var closes atomic.Int32
	var closedEarly atomic.Bool
	exported := &Export{FileSystem: source, close: func() error {
		if !source.finished.Load() {
			closedEarly.Store(true)
		}
		closes.Add(1)
		return nil
	}}
	release := sync.OnceFunc(func() { close(source.release) })
	t.Cleanup(func() {
		release()
		if closes.Load() == 0 {
			_ = exported.Close()
		}
	})
	mountpoint := filepath.Join(t.TempDir(), "mount")
	if err := exported.StartDiagnostics(mountpoint); err != nil {
		t.Fatal(err)
	}
	socket, err := diagnostics.SocketPath(mountpoint)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, "unix", socket)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	requested := make(chan struct{})
	go func() {
		defer close(requested)
		response, err := client.Post("http://compactfs.local/sync", "", nil)
		if err == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
		}
	}()
	select {
	case <-source.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("sync did not enter storage")
	}
	closed := make(chan error, 1)
	go func() { closed <- exported.Close() }()
	select {
	case <-source.canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("export close did not cancel sync")
	}
	if closes.Load() != 0 {
		t.Fatal("storage closed before the sync handler exited")
	}
	release()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("export close did not finish")
	}
	<-requested
	if closedEarly.Load() || closes.Load() != 1 {
		t.Fatal("invalid diagnostic/storage shutdown order")
	}
	if _, err := os.Lstat(socket); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("diagnostic socket retained: %v", err)
	}
	if err := exported.StartDiagnostics(mountpoint); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closed export started diagnostics: %v", err)
	}
}

func TestExportAllowsRetryAfterStorageCloseFailure(t *testing.T) {
	failure := errors.New("storage close failed")
	attempts := 0
	exported := &Export{close: func() error {
		attempts++
		if attempts == 1 {
			return failure
		}
		return nil
	}}
	if err := exported.Close(); !errors.Is(err, failure) {
		t.Fatalf("first close: %v", err)
	}
	if err := exported.Close(); err != nil {
		t.Fatalf("retry close: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("storage close attempts=%d", attempts)
	}
}
