//go:build ignore

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func waitForTestPath(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func TestSyncSetupBarrierWaitsForEveryWorker(t *testing.T) {
	barrier := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- syncSetupBarrier(ctx, barrier, 0, 2) }()
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-ready-0"))
	if _, err := os.Stat(filepath.Join(barrier, "sync-setup-go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worker 0 released timed sync before worker 1 setup: %v", err)
	}

	go func() { results <- syncSetupBarrier(ctx, barrier, 1, 2) }()
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-go"))
}

func TestSyncSetupBarrierPropagatesPeerSetupFailure(t *testing.T) {
	barrier := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- syncSetupBarrier(ctx, barrier, 0, 2) }()
	waitForTestPath(t, filepath.Join(barrier, "sync-setup-ready-0"))
	if err := os.WriteFile(
		filepath.Join(barrier, "sync-setup-failed-1"),
		[]byte("injected setup failure\n"),
		0600,
	); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("barrier released after peer setup failure")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := os.Stat(filepath.Join(barrier, "sync-setup-go")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("barrier published go after failure: %v", err)
	}
}
