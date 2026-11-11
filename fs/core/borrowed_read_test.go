package core

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
)

func TestBorrowedReadSurvivesEvictionWithinBudget(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f, entry := newReadFixture(t, staged, backend.NewMemory())
			ctx := context.Background()
			if err := f.SetResourceLimits(0, 0, 1024); err != nil {
				t.Fatal(err)
			}
			opened, err := f.OpenData(ctx, entry.Inode)
			if err != nil {
				t.Fatal(err)
			}
			file := opened.(*File)
			defer file.Release(ctx)

			dest := bytes.Repeat([]byte{'x'}, 256)
			result, status := file.ReadBorrowed(ctx, dest, 17)
			if status != 0 {
				t.Fatal(status)
			}
			defer result.Done()
			view, ok := result.(*BorrowedReadResult)
			if !ok || !bytes.Equal(dest, bytes.Repeat([]byte{'x'}, len(dest))) {
				t.Fatalf("read copied into destination, result=%T", result)
			}
			if data, code := view.Bytes(nil); code != 0 || len(data) != cap(data) || !bytes.Equal(data, bytes.Repeat([]byte{'A'}, 256)) {
				t.Fatalf("borrowed slice len=%d cap=%d status=%v", len(data), cap(data), code)
			}

			// Loading B evicts A from the one-slot cache. A's reply owns
			// the old bytes, and B cannot consume another borrow budget slot.
			copyResult, status := file.ReadBorrowed(ctx, dest, 1024)
			if status != 0 {
				t.Fatal(status)
			}
			defer copyResult.Done()
			if _, ok := copyResult.(BytesReadResult); !ok || !bytes.Equal(dest, bytes.Repeat([]byte{'B'}, 256)) || f.decoded.Snapshot().Evictions == 0 {
				t.Fatalf("expected budget-limited copy after eviction, result=%T cache=%+v", copyResult, f.decoded.Snapshot())
			}
			// Ordinary public reads still deliver their own writable bytes.
			ordinary, status := file.Read(ctx, dest, 1024)
			if status != 0 {
				t.Fatal(status)
			}
			ordinaryData, code := ordinary.Bytes(dest)
			if code != 0 {
				t.Fatal(code)
			}
			ordinaryData[0] = 'x'
			ordinary.Done()
			if n, err := file.ReadAt(ctx, dest, 1024); n != len(dest) || err != nil || dest[0] != 'B' {
				t.Fatalf("ordinary read mutated cached chunk: n=%d err=%v first=%q", n, err, dest[0])
			}
			if stats := f.StatsSnapshot(); stats.ReadBorrowedOperations != 1 || stats.ReadBorrowedBytes != 256 || stats.ReadBorrowedInFlightBytes != 1024 || stats.ReadBorrowedPeakBytes != 1024 || stats.ReadBorrowedLimitBytes != 1024 {
				t.Fatalf("unexpected borrow counters: operations=%d bytes=%d inFlight=%d peak=%d limit=%d", stats.ReadBorrowedOperations, stats.ReadBorrowedBytes, stats.ReadBorrowedInFlightBytes, stats.ReadBorrowedPeakBytes, stats.ReadBorrowedLimitBytes)
			}

			if err := f.SetResourceLimits(0, 0, 0); err != nil {
				t.Fatal(err)
			}
			uncached, status := file.ReadBorrowed(ctx, dest, 0)
			if status != 0 {
				t.Fatal(status)
			}
			defer uncached.Done()
			if _, ok := uncached.(BytesReadResult); !ok || dest[0] != 'A' {
				t.Fatalf("borrowed an uncached buffer, result=%T", uncached)
			}
			if status := file.Release(ctx); status != 0 {
				t.Fatal(status)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if data, status := view.Bytes(nil); status != 0 || !bytes.Equal(data, bytes.Repeat([]byte{'A'}, 256)) {
				t.Fatalf("eviction/close invalidated retained reply: %v", status)
			}
			view.Done()
			view.Done()
			if stats := f.StatsSnapshot(); stats.ReadBorrowedInFlightBytes != 0 || stats.ReadBorrowedLimitBytes != 0 || view.Size() != 0 {
				t.Fatalf("reply release leaked borrow charge: inFlight=%d limit=%d", stats.ReadBorrowedInFlightBytes, stats.ReadBorrowedLimitBytes)
			}
		})
	}
}

func TestBorrowedReadFallsBackAcrossChunkAndMutableRange(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f, entry := newReadFixture(t, staged, backend.NewMemory())
			ctx := context.Background()
			opened, err := f.OpenData(ctx, entry.Inode)
			if err != nil {
				t.Fatal(err)
			}
			file := opened.(*File)
			defer file.Release(ctx)
			dest := make([]byte, 16)
			cross, status := file.ReadBorrowed(ctx, dest, 1016)
			if status != 0 {
				t.Fatal(status)
			}
			defer cross.Done()
			if _, ok := cross.(BytesReadResult); !ok || string(dest) != "AAAAAAAABBBBBBBB" {
				t.Fatalf("cross-window result=%T data=%q", cross, dest)
			}
			if _, err := file.WriteAt(ctx, []byte("new"), 1); err != nil {
				t.Fatal(err)
			}
			mutable, status := file.ReadBorrowed(ctx, dest, 0)
			if status != 0 {
				t.Fatal(status)
			}
			defer mutable.Done()
			if _, ok := mutable.(BytesReadResult); !ok || string(dest) != "AnewAAAAAAAAAAAA" {
				t.Fatalf("mutable-window result=%T data=%q", mutable, dest)
			}
		})
	}
}
