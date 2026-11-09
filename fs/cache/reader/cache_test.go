package reader

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

func TestResizeDuringLoadPreservesOwnedResultWithoutCaching(t *testing.T) {
	started, finish := make(chan struct{}), make(chan struct{})
	c, err := New(Config{CacheBytes: 1024, Workers: 1}, func(context.Context, chunk.Ref) ([]byte, error) {
		close(started)
		<-finish
		return make([]byte, 1024), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done := make(chan error, 1)
	go func() { _, err := c.Get(context.Background(), chunk.Ref{Hash: "resize", RawSize: 1024}); done <- err }()
	<-started
	if err = c.Resize(0); err != nil {
		t.Fatal(err)
	}
	close(finish)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if s := c.Snapshot(); s.UsedBytes != 0 || s.ReservedBytes != 0 {
		t.Fatalf("shrunk cache retained load: %+v", s)
	}
	if _, err = c.Get(context.Background(), chunk.Ref{Hash: "another", RawSize: 1024}); !errors.Is(err, ErrCapacity) {
		t.Fatalf("oversized request: %v", err)
	}
}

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
	cache := newTestCache(t, Config{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		calls.Add(1)
		select {
		case <-gate:
			return bytes.Repeat([]byte("A"), int(ref.RawSize)), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	defer cache.Close()
	ref := chunk.Ref{Hash: "one", RawSize: 1024}
	ctx, cancel := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() { _, err := cache.Get(ctx, ref); first <- err }()
	waitReadCondition(t, func() bool { return calls.Load() == 1 })
	second := make(chan error, 1)
	go func() {
		data, err := cache.Get(context.Background(), ref)
		if err == nil && !bytes.Equal(data, bytes.Repeat([]byte("A"), 1024)) {
			err = errors.New("shared load returned wrong bytes")
		}
		second <- err
	}()
	waitReadCondition(t, func() bool { return cache.Snapshot().Coalesced == 1 })
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller: %v", err)
	}
	close(gate)
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if _, err := cache.Get(context.Background(), ref); err != nil || calls.Load() != 1 {
		t.Fatalf("repeated read reloaded a chunk: calls=%d err=%v", calls.Load(), err)
	}
}

func TestDecodedCacheBoundsPrefetchAndLeavesDemandSlot(t *testing.T) {
	gate := make(chan struct{})
	cache := newTestCache(t, Config{CacheBytes: 4096, Workers: 4, Ahead: 4}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		select {
		case <-gate:
			return make([]byte, ref.RawSize), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	defer cache.Close()
	for _, hash := range []string{"one", "two", "three", "four", "five"} {
		cache.Prefetch(chunk.Ref{Hash: hash, RawSize: 1024})
	}
	if stats := cache.Snapshot(); stats.InFlight != 2 || stats.Prefetches != 2 || stats.ReservedBytes != 2048 {
		t.Fatalf("unbounded prefetch: %+v", stats)
	}
	done := make(chan error, 1)
	go func() {
		_, err := cache.Get(context.Background(), chunk.Ref{Hash: "demand", RawSize: 1024})
		done <- err
	}()
	waitReadCondition(t, func() bool { return cache.Snapshot().InFlight == 3 })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.Get(ctx, chunk.Ref{Hash: "blocked", RawSize: 1024}); !errors.Is(err, context.Canceled) {
		t.Fatalf("capacity wait ignored cancellation: %v", err)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, hash := range []string{"six", "seven", "eight"} {
		if _, err := cache.Get(context.Background(), chunk.Ref{Hash: hash, RawSize: 1024}); err != nil {
			t.Fatal(err)
		}
		stats := cache.Snapshot()
		if stats.UsedBytes+stats.ReservedBytes > 4096 || stats.InFlight > 4 {
			t.Fatalf("cache budget exceeded: %+v", stats)
		}
	}
	if cache.Snapshot().Evictions == 0 {
		t.Fatal("cache never evicted old chunks")
	}
}

func TestDecodedCacheCloseCancelsAndWaitsForPrefetch(t *testing.T) {
	entered, exited := make(chan struct{}), make(chan struct{})
	cache := newTestCache(t, Config{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		close(entered)
		<-ctx.Done()
		close(exited)
		return nil, ctx.Err()
	})
	cache.Prefetch(chunk.Ref{Hash: "one", RawSize: 1024})
	<-entered
	cache.Close()
	select {
	case <-exited:
	default:
		t.Fatal("close returned while backend was still running")
	}
	if stats := cache.Snapshot(); stats.UsedBytes != 0 || stats.ReservedBytes != 0 || stats.InFlight != 0 {
		t.Fatalf("close retained load state: %+v", stats)
	}
	if _, err := cache.Get(context.Background(), chunk.Ref{Hash: "one", RawSize: 1024}); !errors.Is(err, context.Canceled) {
		t.Fatalf("read after close: %v", err)
	}
}

func TestDecodedCacheDoesNotCacheFailuresOrShareDifferentRepresentations(t *testing.T) {
	var calls atomic.Int64
	cache := newTestCache(t, Config{CacheBytes: 4096, Workers: 2}, func(ctx context.Context, ref chunk.Ref) ([]byte, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("temporary backend error")
		}
		return make([]byte, ref.RawSize), nil
	})
	defer cache.Close()
	ref := chunk.Ref{Hash: "one", RawSize: 1024, Codec: "gzip"}
	if _, err := cache.Get(context.Background(), ref); err == nil {
		t.Fatal("failed load succeeded")
	}
	if _, err := cache.Get(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	ref.Codec = "raw"
	if _, err := cache.Get(context.Background(), ref); err != nil || calls.Load() != 3 {
		t.Fatalf("invalid representation reused a cached result: calls=%d err=%v", calls.Load(), err)
	}
}

func newTestCache(t *testing.T, config Config, load func(context.Context, chunk.Ref) ([]byte, error)) *Cache {
	t.Helper()
	c, err := New(config, load)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewRejectsInvalidCacheConfiguration(t *testing.T) {
	loader := func(context.Context, chunk.Ref) ([]byte, error) { return nil, nil }
	for _, cfg := range []Config{
		{CacheBytes: 0, Workers: 1},
		{CacheBytes: -1, Workers: 1},
		{CacheBytes: 4096, Workers: 0},
		{CacheBytes: 4096, Workers: -1},
		{CacheBytes: 4096, Workers: 1, Ahead: -1},
	} {
		if c, err := New(cfg, loader); err == nil {
			c.Close()
			t.Fatalf("accepted invalid config: %+v", cfg)
		}
	}
	if c, err := New(Config{CacheBytes: 4096, Workers: 1}, nil); err == nil {
		c.Close()
		t.Fatal("accepted nil loader")
	}
}
