package gw

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type backupService struct {
	cancel context.CancelFunc
	done   chan error
}

func startBackupService(t *testing.T, run func(context.Context) error) *backupService {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := &backupService{cancel: cancel, done: make(chan error, 1)}
	go func() { s.done <- run(ctx) }()
	t.Cleanup(func() { s.stop(t) })
	return s
}

func (s *backupService) stop(t *testing.T) {
	t.Helper()
	if s.cancel == nil {
		return
	}
	s.cancel()
	s.cancel = nil
	select {
	case err := <-s.done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("cluster service stop: %v", err)
		}
	case <-time.After(8 * time.Second):
		t.Error("cluster service did not release its storage owners")
	}
}

func backupFreeAddress(t *testing.T) string {
	t.Helper()
	for {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := l.Addr().String()
		// A previously launched goroutine may not have bound its listener
		// yet. Do not hand the same address to another owned test service.
		backupTestAddresses.Lock()
		duplicate := backupTestAddresses.used[address]
		backupTestAddresses.used[address] = true
		backupTestAddresses.Unlock()
		_ = l.Close()
		if !duplicate {
			return address
		}
	}
}

func backupWaitReady(t *testing.T, endpoint string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for {
		response, err := http.Get(endpoint + "/healthz")
		if err == nil {
			status := response.StatusCode
			_ = response.Body.Close()
			if status == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("cluster did not become ready: %s", endpoint)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func serviceConfigHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	directory := filepath.Join(home, ".compactfs")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	return directory
}

func serviceConfigWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

var backupTestAddresses = struct {
	sync.Mutex
	used map[string]bool
}{used: map[string]bool{}}
