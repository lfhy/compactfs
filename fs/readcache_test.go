package fs

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/chunk"
)

func waitReadCondition(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for read condition")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDecodedCacheCoalescesAndSurvivesCallerCancellation(t *testing.T) {
	gate := make(chan struct{})
	var calls atomic.Int64
	cache := newDecodedCache(ReadConfig{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		calls.Add(1)
		select {
		case <-gate:
			return bytes.Repeat([]byte("A"), int(ref.RawSize)), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	defer cache.close()
	ref := chunk.Ref{Hash: "one", RawSize: 1024}
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := cache.get(ctx, ref); first <- err }()
	waitReadCondition(t, func() bool { return calls.Load() == 1 })
	second := make(chan error, 1)
	go func() {
		data, err := cache.get(context.Background(), ref)
		if err == nil && !bytes.Equal(data, bytes.Repeat([]byte("A"), 1024)) {
			err = errors.New("shared load returned wrong bytes")
		}
		second <- err
	}()
	waitReadCondition(t, func() bool { return cache.snapshot().Coalesced == 1 })
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller: %v", err)
	}
	close(gate)
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if _, err := cache.get(context.Background(), ref); err != nil || calls.Load() != 1 {
		t.Fatalf("repeated read reloaded a chunk: calls=%d err=%v", calls.Load(), err)
	}
}

func TestDecodedCacheBoundsPrefetchAndLeavesDemandSlot(t *testing.T) {
	gate := make(chan struct{})
	cache := newDecodedCache(ReadConfig{CacheBytes: 4096, Workers: 4, Ahead: 4}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		select {
		case <-gate:
			return make([]byte, ref.RawSize), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	defer cache.close()
	for _, hash := range []string{"one", "two", "three", "four", "five"} {
		cache.prefetch(chunk.Ref{Hash: hash, RawSize: 1024})
	}
	if stats := cache.snapshot(); stats.InFlight != 3 || stats.Prefetches != 3 || stats.ReservedBytes != 3072 {
		t.Fatalf("unbounded prefetch: %+v", stats)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cache.get(context.Background(), chunk.Ref{Hash: "demand", RawSize: 1024})
		done <- err
	}()
	waitReadCondition(t, func() bool { return cache.snapshot().InFlight == 4 })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.get(ctx, chunk.Ref{Hash: "blocked", RawSize: 1024}); !errors.Is(err, context.Canceled) {
		t.Fatalf("capacity wait ignored cancellation: %v", err)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, hash := range []string{"six", "seven", "eight"} {
		if _, err := cache.get(context.Background(), chunk.Ref{Hash: hash, RawSize: 1024}); err != nil {
			t.Fatal(err)
		}
		stats := cache.snapshot()
		if stats.UsedBytes+stats.ReservedBytes > 4096 || stats.InFlight > 4 {
			t.Fatalf("cache budget exceeded: %+v", stats)
		}
	}
	if cache.snapshot().Evictions == 0 {
		t.Fatal("cache never evicted old chunks")
	}
}

func TestDecodedCacheCloseCancelsAndWaitsForPrefetch(t *testing.T) {
	entered, exited := make(chan struct{}), make(chan struct{})
	cache := newDecodedCache(ReadConfig{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		close(entered)
		<-ctx.Done()
		close(exited)
		return nil, ctx.Err()
	})
	cache.prefetch(chunk.Ref{Hash: "one", RawSize: 1024})
	<-entered
	cache.close()
	select {
	case <-exited:
	default:
		t.Fatal("close returned while backend was still running")
	}
	if stats := cache.snapshot(); stats.UsedBytes != 0 || stats.ReservedBytes != 0 || stats.InFlight != 0 {
		t.Fatalf("close retained load state: %+v", stats)
	}
	if _, err := cache.get(context.Background(), chunk.Ref{Hash: "one", RawSize: 1024}); !errors.Is(err, context.Canceled) {
		t.Fatalf("read after close: %v", err)
	}
}

func TestDecodedCacheDoesNotCacheFailuresOrShareDifferentRepresentations(t *testing.T) {
	var calls atomic.Int64
	cache := newDecodedCache(ReadConfig{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("temporary backend error")
		}
		return make([]byte, ref.RawSize), nil
	})
	defer cache.close()
	ref := chunk.Ref{Hash: "one", RawSize: 1024, Codec: "gzip"}
	if _, err := cache.get(context.Background(), ref); err == nil {
		t.Fatal("failed load succeeded")
	}
	if _, err := cache.get(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	ref.Codec = "raw"
	if _, err := cache.get(context.Background(), ref); err != nil || calls.Load() != 3 {
		t.Fatalf("invalid representation reused a cached result: calls=%d err=%v", calls.Load(), err)
	}
}
