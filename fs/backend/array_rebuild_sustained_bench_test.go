package backend

import (
	"bytes"
	"context"
	"errors"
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
	for _, layout := range []struct {
		level          string
		n, group, k, m int
	}{
		{level: "raid10", n: 6},
		{level: "ec", n: 6, k: 4, m: 2},
	} {
		b.Run(layout.level, func(b *testing.B) {
			ctx := context.Background()
			dir, err := os.MkdirTemp(root, "array-rebuild-sustained-"+layout.level+"-")
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = os.RemoveAll(dir) })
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
			for i := 0; i < objects; i++ {
				key := fmt.Sprintf("seed/%06d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					b.Fatalf("seed %d: %v", i, err)
				}
			}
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
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(dir, "rebuild-state")})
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
			var wg sync.WaitGroup
			var failuresMu sync.Mutex
			var failures []error
			writeStart := time.Now()
			for worker := 0; worker < writers; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := worker; i < objects; i += writers {
						key := fmt.Sprintf("concurrent/%06d", i)
						payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
						if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
							failuresMu.Lock()
							failures = append(failures, fmt.Errorf("%s: %w", key, err))
							failuresMu.Unlock()
							return
						}
					}
				}(worker)
			}
			wg.Wait()
			writeDuration := time.Since(writeStart)
			if err := errors.Join(failures...); err != nil {
				b.Fatal(err)
			}
			var rebuild struct {
				status ArrayRebuildStatus
				err    error
			}
			select {
			case rebuild = <-rebuildDone:
			case <-time.After(5 * time.Minute):
				b.Fatal("rebuild did not finish")
			}
			if rebuild.err != nil {
				b.Fatalf("rebuild: %v", rebuild.err)
			}
			if rebuild.status.State != arrayRebuildComplete || rebuild.status.Failed != 0 {
				b.Fatalf("unexpected rebuild status: %+v", rebuild.status)
			}
			for i := 0; i < objects; i++ {
				for _, prefix := range []string{"seed", "concurrent"} {
					key := fmt.Sprintf("%s/%06d", prefix, i)
					payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
					got, err := readArrayPayload(ctx, a, key)
					if err != nil {
						b.Fatalf("readback %s: %v", key, err)
					}
					if !bytes.Equal(got, payload) {
						b.Fatalf("readback mismatch for %s", key)
					}
				}
			}
			rebuilt := time.Since(started)
			b.ReportMetric(float64(objects)/writeDuration.Seconds(), "concurrent-files/s")
			b.ReportMetric(float64(objects)/rebuilt.Seconds(), "seeded-and-concurrent/s")
			b.ReportMetric(rebuilt.Seconds(), "rebuild-s")
			b.Logf("%s objects=%d writers=%d write=%s rebuild=%s status=%+v",
				layout.level, objects, writers, writeDuration, rebuilt, rebuild.status)
		})
	}
}
