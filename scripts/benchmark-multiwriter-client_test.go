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

func TestMutationNameKeepsFlatDatasetIdentity(t *testing.T) {
	cases := []struct {
		base, prefix string
		flat         bool
		want         string
		wantError    bool
	}{
		{"meta100000-f0000000000", "", true, "meta100000-f0000000000", false},
		{"mut100000-f0000000000", "f", true, "mut100000-f0000000000", false},
		{"mut100000-f0000000000", "r", true, "mut100000-r0000000000", false},
		{"mut100000-r0000000000", "", true, "mut100000-r0000000000", false},
		{"mut100000-r0000000000", "r", true, "mut100000-r0000000000", false},
		{"f0000000000", "r", false, "r0000000000", false},
		{"mut100000-other", "r", true, "", true},
	}
	for _, test := range cases {
		got, err := mutationName(test.base, test.prefix, test.flat)
		if test.wantError {
			if err == nil {
				t.Fatalf("mutationName(%q, %q, %v) unexpectedly succeeded with %q",
					test.base, test.prefix, test.flat, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("mutationName(%q, %q, %v): %v", test.base, test.prefix, test.flat, err)
		}
		if got != test.want {
			t.Fatalf("mutationName(%q, %q, %v)=%q, want %q",
				test.base, test.prefix, test.flat, got, test.want)
		}
	}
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
