package backend

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sustainedMatrixOperationCeiling is the user-approved limit for one
// independent benchmark matrix. It counts seeded records plus every overwrite
// attempt; it is not a byte or time limit.
const sustainedMatrixOperationCeiling = 1_000_000

type sustainedWriteMode string

const (
	sustainedWriteCreate    sustainedWriteMode = "create"
	sustainedWriteOverwrite sustainedWriteMode = "overwrite"
)

type sustainedBenchConfig struct {
	objects        int
	writers        int
	setupWorkers   int
	rebuildTimeout time.Duration
	keep           bool
	rebuildWorkers int
	writeMode      sustainedWriteMode
	writeDuration  time.Duration
	writeInterval  time.Duration
	layout         string
}

func loadSustainedBenchConfig(getenv func(string) string) (sustainedBenchConfig, error) {
	config := sustainedBenchConfig{objects: 1000, writers: 4, setupWorkers: 8, rebuildTimeout: 30 * time.Minute, rebuildWorkers: 1, layout: "both"}
	parseInt := func(name string, target *int, minimum, maximum int) error {
		raw := getenv(name)
		if raw == "" {
			return nil
		}
		value, err := strconv.Atoi(raw)
		if err != nil || value < minimum || value > maximum {
			return fmt.Errorf("invalid %s %q", name, raw)
		}
		*target = value
		return nil
	}
	for _, item := range []struct {
		name             string
		target           *int
		minimum, maximum int
	}{
		{"CPFS_ARRAY_REBUILD_BENCH_OBJECTS", &config.objects, 1, 100000},
		{"CPFS_ARRAY_REBUILD_BENCH_WRITERS", &config.writers, 1, 32},
		{"CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS", &config.setupWorkers, 1, 32},
		{"CPFS_ARRAY_REBUILD_BENCH_WORKERS", &config.rebuildWorkers, 1, 32},
	} {
		if err := parseInt(item.name, item.target, item.minimum, item.maximum); err != nil {
			return sustainedBenchConfig{}, err
		}
	}
	if raw := getenv("CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value < time.Minute || value > 6*time.Hour {
			return sustainedBenchConfig{}, fmt.Errorf("invalid CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT %q", raw)
		}
		config.rebuildTimeout = value
	}
	if raw := getenv("CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value < time.Second || value > 4*time.Hour {
			return sustainedBenchConfig{}, fmt.Errorf("invalid CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION %q", raw)
		}
		config.writeDuration = value
	}
	if raw := getenv("CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL"); raw != "" {
		value, err := time.ParseDuration(raw)
		if err != nil || value < 0 || value > time.Second {
			return sustainedBenchConfig{}, fmt.Errorf("invalid CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL %q", raw)
		}
		config.writeInterval = value
	}
	config.writeMode = sustainedWriteCreate
	if config.writeDuration > 0 {
		config.writeMode = sustainedWriteOverwrite
	}
	if raw := getenv("CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE"); raw != "" {
		switch sustainedWriteMode(raw) {
		case sustainedWriteCreate, sustainedWriteOverwrite:
			config.writeMode = sustainedWriteMode(raw)
		default:
			return sustainedBenchConfig{}, fmt.Errorf("invalid CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE %q", raw)
		}
	}
	if config.writeDuration > 0 && config.writeMode != sustainedWriteOverwrite {
		return sustainedBenchConfig{}, fmt.Errorf("a bounded write duration requires overwrite mode so the one-million-operation ceiling remains enforceable")
	}
	if config.writeMode == sustainedWriteCreate && config.objects*2 > sustainedMatrixOperationCeiling {
		return sustainedBenchConfig{}, fmt.Errorf("create mode would exceed the %d-operation matrix ceiling", sustainedMatrixOperationCeiling)
	}
	config.keep = getenv("CPFS_ARRAY_REBUILD_BENCH_KEEP") == "1"
	if raw := getenv("CPFS_ARRAY_REBUILD_BENCH_LAYOUT"); raw != "" {
		switch raw {
		case "both", "raid10", "ec":
			config.layout = raw
		default:
			return sustainedBenchConfig{}, fmt.Errorf("invalid CPFS_ARRAY_REBUILD_BENCH_LAYOUT %q", raw)
		}
	}
	return config, nil
}

func reserveSustainedOperation(counter *atomic.Uint64, limit uint64) bool {
	for {
		current := counter.Load()
		if current >= limit {
			return false
		}
		if counter.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func validateSustainedCoverage(mode sustainedWriteMode, duration time.Duration, exhausted, rebuildFinishedDuringWrites bool) error {
	if exhausted && !rebuildFinishedDuringWrites {
		return fmt.Errorf("the %d-operation matrix ceiling was reached before rebuild completion; this run does not cover the rebuild window", sustainedMatrixOperationCeiling)
	}
	if mode == sustainedWriteOverwrite && duration > 0 && !rebuildFinishedDuringWrites {
		return fmt.Errorf("write duration %s ended before rebuild completion; increase duration or reduce write rate; this run does not cover the rebuild window", duration)
	}
	return nil
}

// sustainedExpectedPayload regenerates the final payload of one seeded key from
// its last overwrite version. The harness records only version numbers so a
// large matrix does not retain one full body per object.
func sustainedExpectedPayload(i int, version uint64) []byte {
	key := fmt.Sprintf("seed/%06d", i)
	size := []int{0, 1, 4097}[i%3]
	if version == 0 {
		return arrayRebuildPayload(key, size)
	}
	return arrayRebuildPayload(fmt.Sprintf("overwrite/%d/%s", version, key), size)
}

// runSustainedOverwriteWindow keeps overwriting a fixed seeded key set while a
// background rebuild is active. Each key belongs to exactly one writer, so the
// final version of every key is deterministic without per-key locks. The
// operation counter is reserved before each Put and is shared with the matrix
// ceiling; a caller that reaches the ceiling before rebuild completion must
// report failed coverage rather than extrapolate a longer run.
func runSustainedOverwriteWindow(ctx context.Context, a *Array, objects, writers int, duration, interval time.Duration, limit uint64, versions []uint64, rebuildFinished <-chan struct{}) (uint64, bool, error) {
	if objects != len(versions) || limit == 0 {
		return 0, false, fmt.Errorf("invalid overwrite window objects=%d versions=%d limit=%d", objects, len(versions), limit)
	}
	if writers > objects {
		writers = objects
	}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	start := time.Now()
	once := duration == 0
	var operations atomic.Uint64
	var exhausted atomic.Bool
	var firstErr error
	var errMu sync.Mutex
	stop := func() bool {
		if writeCtx.Err() != nil {
			return true
		}
		if !once && duration > 0 && time.Since(start) >= duration {
			return true
		}
		select {
		case <-rebuildFinished:
			return true
		default:
			return false
		}
	}
	var wg sync.WaitGroup
	for worker := 0; worker < writers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			version := uint64(0)
			for !stop() {
				for i := worker; i < objects; i += writers {
					if stop() {
						return
					}
					if !reserveSustainedOperation(&operations, limit) {
						exhausted.Store(true)
						return
					}
					version++
					key := fmt.Sprintf("seed/%06d", i)
					payload := sustainedExpectedPayload(i, version)
					if err := a.Put(writeCtx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = err
							cancel()
						}
						errMu.Unlock()
						return
					}
					versions[i] = version
					if interval > 0 {
						timer := time.NewTimer(interval)
						select {
						case <-timer.C:
						case <-writeCtx.Done():
							if !timer.Stop() {
								select {
								case <-timer.C:
								default:
								}
							}
							return
						}
					}
				}
				if once {
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	errMu.Lock()
	err := firstErr
	errMu.Unlock()
	return operations.Load(), exhausted.Load(), err
}

// BenchmarkArrayRebuildSustainedWrite measures one bounded real-Local rebuild
// window while independent writers keep creating new objects. It is a
// diagnostic, not a formal qualification: all members share the same host and
// filesystem, and the "fault" is an empty replacement directory rather than a
// physical hot-swap or EIO device.
//
// CPFS_ARRAY_REBUILD_BENCH_ROOT must name an isolated disk2/disk4 directory.
// CPFS_ARRAY_REBUILD_BENCH_OBJECTS bounds the seeded object set (default 1000,
// max 100000). CPFS_ARRAY_REBUILD_BENCH_WRITERS bounds concurrent Put callers
// (default 4, max 32).
// CPFS_ARRAY_REBUILD_BENCH_SETUP_WORKERS bounds seed and readback workers
// (default 8, max 32); these phases are setup/verification, not the measured
// rebuild-window throughput.
// CPFS_ARRAY_REBUILD_BENCH_REBUILD_TIMEOUT bounds one layout's wait for the
// background rebuild (default 30m). A real 100k EC rebuild can exceed five
// minutes while still making progress. CPFS_ARRAY_REBUILD_BENCH_KEEP=1 retains
// the isolated member trees and skips the potentially slow cleanup.
// CPFS_ARRAY_REBUILD_BENCH_WORKERS bounds concurrent object repairs (default 1,
// max 32); it does not change seed/write concurrency or durability boundaries.
// CPFS_ARRAY_REBUILD_BENCH_WRITE_MODE selects create (default) or overwrite.
// CPFS_ARRAY_REBUILD_BENCH_WRITE_DURATION (1s..4h) selects the overwrite window
// and implies overwrite mode. CPFS_ARRAY_REBUILD_BENCH_WRITE_INTERVAL (0..1s)
// optionally paces each writer. Every matrix counts seeded records plus every
// attempted overwrite against the hard 1,000,000-operation ceiling. A run that
// hits the ceiling or ends its requested duration before rebuild completion
// fails rather than claiming the full rebuild window was covered.
// CPFS_ARRAY_REBUILD_BENCH_LAYOUT selects both (default), raid10 or ec so a
// long matrix can be split into independently retained single-layout runs.
func BenchmarkArrayRebuildSustainedWrite(b *testing.B) {
	root := os.Getenv("CPFS_ARRAY_REBUILD_BENCH_ROOT")
	if root == "" {
		b.Skip("CPFS_ARRAY_REBUILD_BENCH_ROOT must name an isolated disk root")
	}
	config, err := loadSustainedBenchConfig(os.Getenv)
	if err != nil {
		b.Fatal(err)
	}
	objects, writers, setupWorkers, rebuildTimeout := config.objects, config.writers, config.setupWorkers, config.rebuildTimeout
	keep, rebuildWorkers := config.keep, config.rebuildWorkers
	for _, layout := range []struct {
		level          string
		n, group, k, m int
	}{
		{level: "raid10", n: 6},
		{level: "ec", n: 6, k: 4, m: 2},
	} {
		if config.layout != "both" && config.layout != layout.level {
			continue
		}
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
			versions := make([]uint64, objects)
			if err := runWorkers(setupWorkers, objects, func(ctx context.Context, i int) error {
				payload := sustainedExpectedPayload(i, 0)
				return a.Put(ctx, fmt.Sprintf("seed/%06d", i), bytes.NewReader(payload), int64(len(payload)))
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
			rebuildFinished := make(chan struct{})
			started := time.Now()
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(dir, "rebuild-state"), Workers: rebuildWorkers})
				rebuildDone <- struct {
					status ArrayRebuildStatus
					err    error
				}{status, err}
				close(rebuildFinished)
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
			var writerErr error
			var written uint64
			var exhausted bool
			readbackObjects := objects * 2
			switch config.writeMode {
			case sustainedWriteCreate:
				writerErr = runWorkers(writers, objects, func(ctx context.Context, i int) error {
					key := fmt.Sprintf("concurrent/%06d", i)
					payload := arrayRebuildPayload(key, []int{0, 1, 4097}[i%3])
					return a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
				})
				written = uint64(objects)
			case sustainedWriteOverwrite:
				readbackObjects = objects
				written, exhausted, writerErr = runSustainedOverwriteWindow(ctx, a, objects, writers,
					config.writeDuration, config.writeInterval, sustainedMatrixOperationCeiling-uint64(objects), versions, rebuildFinished)
			default:
				b.Fatalf("unsupported write mode %q", config.writeMode)
			}
			writeDuration := time.Since(writeStart)
			if writerErr != nil {
				cancel()
			}
			rebuildFinishedDuringWrites := false
			select {
			case <-rebuildFinished:
				rebuildFinishedDuringWrites = true
			default:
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
			if err := validateSustainedCoverage(config.writeMode, config.writeDuration, exhausted, rebuildFinishedDuringWrites); err != nil {
				b.Fatal(err)
			}
			readbackStart := time.Now()
			if err := runWorkers(setupWorkers, readbackObjects, func(ctx context.Context, i int) error {
				n := i % objects
				var key string
				var payload []byte
				if config.writeMode == sustainedWriteOverwrite {
					key = fmt.Sprintf("seed/%06d", n)
					payload = sustainedExpectedPayload(n, versions[n])
				} else {
					prefix := "seed"
					if i >= objects {
						prefix = "concurrent"
					}
					key = fmt.Sprintf("%s/%06d", prefix, n)
					payload = arrayRebuildPayload(key, []int{0, 1, 4097}[n%3])
				}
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
			b.ReportMetric(float64(written)/writeDuration.Seconds(), "write-ops/s")
			b.ReportMetric(float64(uint64(objects)+written)/rebuilt.Seconds(), "seeded-and-written/s")
			b.ReportMetric(float64(uint64(objects)+written), "matrix-operations")
			b.ReportMetric(rebuilt.Seconds(), "rebuild-s")
			b.ReportMetric(seedDuration.Seconds(), "seed-s")
			b.ReportMetric(readbackDuration.Seconds(), "readback-s")
			exhaustedText := ""
			if exhausted {
				exhaustedText = " ceiling-reached-during-rebuild=true"
			}
			b.Logf("%s mode=%s objects=%d writers=%d setup_workers=%d rebuild_workers=%d write_duration=%s write_interval=%s write_ops=%d matrix_operations=%d record_operations_rebuild_covered=%t seed=%s write=%s rebuild=%s readback=%s status=%+v%s",
				layout.level, config.writeMode, objects, writers, setupWorkers, rebuildWorkers,
				config.writeDuration, config.writeInterval, written, uint64(objects)+written, rebuildFinishedDuringWrites,
				seedDuration, writeDuration, rebuilt, readbackDuration, rebuild.status, exhaustedText)
		})
	}
}
