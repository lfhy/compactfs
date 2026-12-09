package backend

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

// BenchmarkArrayRebuildSustainedWrite measures one bounded real-Local rebuild
// window while independent writers keep creating new objects. It is a
// diagnostic, not a formal qualification: all members share the same host and
// filesystem, and the "fault" is an empty replacement directory rather than a
// physical hot-swap or EIO device.
//
// CPFS_ARRAY_REBUILD_BENCH_ROOT must name an isolated disk2/disk4 directory.
// CPFS_ARRAY_REBUILD_BENCH_OBJECTS bounds the seeded and concurrent object
// counts per layout (default 1000, max 100000). CPFS_ARRAY_REBUILD_BENCH_WRITERS
// bounds concurrent Put callers (default 4, max 32).
// CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS bounds seed and readback workers
// (default 8, max 32); these phases are setup/verification, not the measured
// rebuild-window throughput.
// CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT bounds one layout's wait for the
// background rebuild (default 30m). A real 100k EC rebuild can exceed five
// minutes while still making progress. CPFS_ARRAY_REBUILD_BENCH_KEEP=1 retains
// the isolated member trees and skips the potentially slow cleanup.
// CPFS_ARRAY_REBUILD_BENCH_WORKERS bounds concurrent object repairs (default 1,
// max 32); it does not change seed/write concurrency or durability boundaries.
func BenchmarkArrayRebuildSustainedWrite(b *testing.B) {
	root := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_ROOT")
	if root == "" {
		b.Skip("CPFS_ARRAY_REBUILD_BENCH_ROOT must name an isolated disk root")
	}
	objects := 1000
	if raw := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_OBJECTS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100000 {
			b.Fatalf("invalid CPFS_ARRAY_REBUILD_BENCH_OBJECTS %q", raw)
		}
		objects = value
	}
	writers := 4
	if raw := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_WRITERS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 32 {
			b.Fatalf("invalid CPFS_ARRAY_REBUILD_BENCH_WRITERS %q", raw)
		}
		writers = value
	}
	setupWorkers := 8
	if raw := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 32 {
			b.Fatalf("invalid CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS %q", raw)
		}
		setupWorkers = value
	}
	rebuildTimeout := 30 * time.Minute
	if raw := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value < time.Minute || value > 6*time.Hour {
			b.Fatalf("invalid CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT %q", raw)
		}
		rebuildTimeout = value
	}
	keep := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_KEEP") == "1"
	rebuildWorkers := 1
	if raw := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_WORKERS"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 32 {
			b.Fatalf("invalid CPFS_ARRAY_REBUILD_BENCH_WORKERS %q", raw)
		}
		rebuildWorkers = value
	}
	for _, layout := range []struct {
		level          string
		n, group, k, m int
	}{
		{level: "raid10", n: 6},
		{level: "ec", n: 6, k: 4, m: 2},
	} {
		b.Run(layout.level, func(b *testing.B) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dir, err := os.MkdirTemp(root, "array-rebuild-sustained-"+layout.level+"-")
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if keep {
					b.Logf("retained benchmark root: %s", dir)
					return
				}
				_ = os.RemoveAll(dir)
			})
			options := ArrayOptions{
				ID: "rebuild-sustained-" + layout.level, Level: layout.level,
				GroupSize: layout.group, DataShards: layout.k, ParityShards: layout.m,
				TempDir: filepath.Join(dir, "tmp"), Parallel: layout.n,
			}
			if err := os.MkdirAll(options.TempDir, 0o700); err != nil {
				b.Fatal(err)
			}
			locals := make([]*Local, layout.n)
			directories := make([]string, layout.n)
			for i := 0; i < layout.n; i++ {
				directories[i] = filepath.Join(dir, fmt.Sprintf("member-%d", i))
				local, err := NewLocal(directories[i])
				if err != nil {
					b.Fatal(err)
				}
				locals[i] = local
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				b.Fatal(err)
			}
			runWorkers := func(workers, count int, fn func(context.Context, int) error) error {
				if workers > count {
					workers = count
				}
				var wg sync.WaitGroup
				var mu sync.Mutex
				var first error
				for worker := 0; worker < workers; worker++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						for i := worker; i < count; i += workers {
							if err := fn(ctx, i); err != nil {
								mu.Lock()
								if first == nil {
									first = err
									cancel()
								}
								mu.Unlock()
								return
							}
						}
					}(worker)
				}
				wg.Wait()
				return first
			}
			seedStart := time.Now()
			if err := runWorkers(setupWorkers, objects, func(ctx context.Context, i int) error {
				key := fmt.Sprintf("seed/%06d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
				return a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
			}); err != nil {
				b.Fatalf("seed: %v", err)
			}
			seedDuration := time.Since(seedStart)
			if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
				b.Fatal(err)
			}
			if err := os.MkdirAll(directories[0], 0o755); err != nil {
				b.Fatal(err)
			}
			rebuildDone := make(chan struct {
				status ArrayRebuildStatus
				err    error
			}, 1)
			started := time.Now()
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(dir, "rebuild-state"), Workers: rebuildWorkers})
				rebuildDone <- struct {
					status ArrayRebuildStatus
					err    error
				}{status, err}
			}()
			deadline := time.Now().Add(60 * time.Second)
			for {
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err == nil {
					break
				}
				if time.Now().After(deadline) {
					b.Fatal("replacement superblock was not initialized")
				}
				time.Sleep(5 * time.Millisecond)
			}
			writeStart := time.Now()
			writerErr := runWorkers(writers, objects, func(ctx context.Context, i int) error {
				key := fmt.Sprintf("concurrent/%06d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
				return a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
			})
			writeDuration := time.Since(writeStart)
			if writerErr != nil {
				cancel()
			}
			var rebuild struct {
				status ArrayRebuildStatus
				err    error
			}
			select {
			case rebuild = <-rebuildDone:
			case <-time.After(rebuildTimeout):
				b.Fatal("rebuild did not finish")
			}
			if writerErr != nil {
				b.Fatalf("concurrent writes: %v (rebuild: %v)", writerErr, rebuild.err)
			}
			if rebuild.err != nil {
				b.Fatalf("rebuild: %v", rebuild.err)
			}
			if rebuild.status.State != arrayRebuildComplete || rebuild.status.Failed != 0 {
				b.Fatalf("unexpected rebuild status: %+v", rebuild.status)
			}
			readbackStart := time.Now()
			if err := runWorkers(setupWorkers, objects*2, func(ctx context.Context, i int) error {
				n := i % objects
				prefix := "seed"
				if i >= objects {
					prefix = "concurrent"
				}
				key := fmt.Sprintf("%s/%06d", prefix, n)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097}[n%3])
				got, err := readArrayPayload(ctx, a, key)
				if err != nil {
					return fmt.Errorf("readback %s: %w", key, err)
				}
				if !bytes.Equal(got, payload) {
					return fmt.Errorf("readback mismatch for %s", key)
				}
				return nil
			}); err != nil {
				b.Fatal(err)
			}
			readbackDuration := time.Since(readbackStart)
			rebuilt := time.Since(started)
			b.ReportMetric(float64(objects)/writeDuration.Seconds(), "concurrent-files/s")
			b.ReportMetric(float64(objects)/rebuilt.Seconds(), "seeded-and-concurrent/s")
			b.ReportMetric(rebuilt.Seconds(), "rebuild-s")
			b.ReportMetric(seedDuration.Seconds(), "seed-s")
			b.ReportMetric(readbackDuration.Seconds(), "readback-s")
			b.Logf("%s objects=%d writers=%d setup_workers=%d rebuild_workers=%d seed=%s write=%s rebuild=%s readback=%s status=%+v",
				layout.level, objects, writers, setupWorkers, rebuildWorkers, seedDuration, writeDuration, rebuilt, readbackDuration, rebuild.status)
		})
	}
}
