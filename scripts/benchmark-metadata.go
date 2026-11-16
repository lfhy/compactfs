//go:build ignore

// Run with: CGO_ENABLED=0 GOWORK=off go run scripts/benchmark-metadata.go -h
// Paths must be isolated test directories. This tool never drops global caches.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
)

type report struct {
	Action           string  `json:"action"`
	Root             string  `json:"root"`
	Files            int     `json:"files"`
	Directories      int     `json:"directories"`
	Concurrency      int     `json:"concurrency"`
	Operations       int64   `json:"operations"`
	Seconds          float64 `json:"seconds"`
	OpsPerSecond     float64 `json:"ops_per_second"`
	P50NS            int64   `json:"p50_ns,omitempty"`
	P95NS            int64   `json:"p95_ns,omitempty"`
	P99NS            int64   `json:"p99_ns,omitempty"`
	FirstBatchNS     int64   `json:"first_batch_ns,omitempty"`
	OpenEINTRRetries int64   `json:"open_eintr_retries"`
	Repeats          int     `json:"repeats"`
	LatencySampled   bool    `json:"latency_sampled"`
	PathsPrecomputed bool    `json:"paths_precomputed"`
	QueryPattern     string  `json:"query_pattern,omitempty"`
	Errors           int64   `json:"errors"`
	FirstError       string  `json:"first_error,omitempty"`
}

func queryPaths(root string, files, dirs int) []string {
	paths := make([]string, files)
	perDir := files / dirs
	for i := range paths {
		paths[i] = filepath.Join(root, fmt.Sprintf("d%06d", i/perDir), fmt.Sprintf("f%09d", i%perDir))
	}
	return paths
}

type queryResult struct {
	operations, failures, retries int64
	firstError                    string
}

// Each worker owns its counters and latency slots until Wait returns. Paths
// are immutable. There is no per-query shared counter or lock on success.
func runQueries(action, pattern string, paths []string, operations, parallel int, latencies []int64) queryResult {
	results := make([]queryResult, parallel)
	sequential := pattern == "sequential"
	var wg sync.WaitGroup
	for w := 0; w < parallel; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			var result queryResult
			state := uint64(20261104 + worker)
			for i := worker; i < operations; i += parallel {
				var p string
				if sequential {
					p = paths[i%len(paths)]
				} else {
					state = state*6364136223846793005 + 1442695040888963407
					p = paths[(state>>16)%uint64(len(paths))]
				}
				var started time.Time
				if latencies != nil {
					started = time.Now()
				}
				var err error
				if action == "stat" {
					_, err = os.Stat(p)
				} else {
					var retries int64
					retries, err = lookupPath(p, unix.Openat, unix.Close)
					result.retries += retries
				}
				if latencies != nil {
					latencies[i] = time.Since(started).Nanoseconds()
				}
				if err != nil {
					result.failures++
					if result.firstError == "" {
						result.firstError = err.Error()
					}
				}
				result.operations++
			}
			results[worker] = result
		}(w)
	}
	wg.Wait()
	var total queryResult
	for _, result := range results {
		total.operations += result.operations
		total.failures += result.failures
		total.retries += result.retries
		if total.firstError == "" {
			total.firstError = result.firstError
		}
	}
	return total
}

// lookupPath owns a descriptor only after a successful O_PATH open. An
// interrupted open has no descriptor to release and is safe to retry. Close is
// called exactly once: retrying an interrupted close could close a reused FD.
func lookupPath(path string, openAt func(int, string, int, uint32) (int, error), closeFD func(int) error) (int64, error) {
	var retries int64
	for {
		fd, err := openAt(unix.AT_FDCWD, path, unix.O_PATH|unix.O_CLOEXEC, 0)
		if err == unix.EINTR {
			retries++
			continue
		}
		if err != nil {
			return retries, err
		}
		return retries, closeFD(fd)
	}
}

func main() {
	action := flag.String("action", "stat", "seed, stat, lookup (openat O_PATH), readdir, or readdir-stat")
	root := flag.String("root", "", "owned isolated test directory")
	files := flag.Int("files", 100000, "total file count")
	dirs := flag.Int("directories", 1, "number of directories (files distributed evenly)")
	operations := flag.Int("operations", 100000, "number of stat/lookup operations")
	queryPattern := flag.String("query-pattern", "random", "stat/lookup access pattern: random or sequential")
	parallel := flag.Int("concurrency", 1, "worker count")
	batch := flag.Int("batch", 256, "directory page size")
	repeats := flag.Int("repeats", 1, "complete directory passes; readdir/readdir-stat only")
	latency := flag.Bool("latency", true, "sample every stat/lookup latency; false omits per-query clocks and latency storage")
	flag.Parse()
	if *root == "" || *files < 1 || *dirs < 1 || *files%*dirs != 0 || *parallel < 1 || *operations < 1 || *batch < 1 || *repeats < 1 {
		fmt.Fprintln(os.Stderr, "root required; positive sizes; files must be divisible by directories")
		os.Exit(2)
	}
	if *queryPattern != "random" && *queryPattern != "sequential" {
		fmt.Fprintln(os.Stderr, "query-pattern must be random or sequential")
		os.Exit(2)
	}
	directoryAction := *action == "readdir" || *action == "readdir-stat"
	if (directoryAction && *parallel != 1) || (!directoryAction && *repeats != 1) {
		fmt.Fprintln(os.Stderr, "directory actions are serial; repeats applies only to directory actions")
		os.Exit(2)
	}
	r := report{Action: *action, Root: *root, Files: *files, Directories: *dirs, Concurrency: *parallel, Repeats: *repeats}
	count, failures := atomic.Int64{}, atomic.Int64{}
	var openEINTRRetries atomic.Int64
	var firstErr string
	var errMu sync.Mutex
	fail := func(err error) {
		if err != nil {
			failures.Add(1)
			errMu.Lock()
			if firstErr == "" {
				firstErr = err.Error()
			}
			errMu.Unlock()
		}
	}
	perDir := *files / *dirs
	name := func(index int) string {
		return filepath.Join(*root, fmt.Sprintf("d%06d", index/perDir), fmt.Sprintf("f%09d", index%perDir))
	}
	var latencies []int64
	var paths []string
	if *action == "stat" || *action == "lookup" {
		paths = queryPaths(*root, *files, *dirs)
		r.PathsPrecomputed = true
		r.QueryPattern = *queryPattern
		if *latency {
			latencies = make([]int64, *operations)
			r.LatencySampled = true
		}
	}
	started := time.Now()
	switch *action {
	case "seed":
		if err := os.MkdirAll(*root, 0755); err != nil {
			fail(err)
			break
		}
		for i := 0; i < *dirs; i++ {
			if err := os.Mkdir(filepath.Join(*root, fmt.Sprintf("d%06d", i)), 0755); err != nil {
				fail(err)
			}
		}
		var wg sync.WaitGroup
		for w := 0; w < *parallel; w++ {
			wg.Add(1)
			go func(worker int) {
				defer wg.Done()
				for i := worker; i < *files; i += *parallel {
					f, err := os.OpenFile(name(i), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
					if err == nil {
						err = f.Close()
					}
					fail(err)
					count.Add(1)
				}
			}(w)
		}
		wg.Wait()
	case "stat", "lookup":
		result := runQueries(*action, *queryPattern, paths, *operations, *parallel, latencies)
		count.Store(result.operations)
		failures.Store(result.failures)
		openEINTRRetries.Store(result.retries)
		firstErr = result.firstError
	case "readdir", "readdir-stat":
		var completed int64
		for pass := 0; pass < *repeats; pass++ {
			for d := 0; d < *dirs; d++ {
				dir := filepath.Join(*root, fmt.Sprintf("d%06d", d))
				f, err := os.Open(dir)
				if err != nil {
					fail(err)
					continue
				}
				// Verify membership and uniqueness without a per-name Go map.
				seen := make([]uint64, (perDir+63)/64)
				unique := 0
				for {
					var t time.Time
					if r.FirstBatchNS == 0 {
						t = time.Now()
					}
					entries, err := f.ReadDir(*batch)
					if r.FirstBatchNS == 0 {
						r.FirstBatchNS = time.Since(t).Nanoseconds()
					}
					for _, entry := range entries {
						value := entry.Name()
						var index uint64
						var parseErr error
						if len(value) == 10 {
							index, parseErr = strconv.ParseUint(value[1:], 10, 64)
						}
						if len(value) != 10 || value[0] != 'f' || parseErr != nil || index >= uint64(perDir) {
							fail(fmt.Errorf("unexpected directory item %q", value))
						} else if seen[index/64]&(uint64(1)<<(index%64)) != 0 {
							fail(fmt.Errorf("duplicate directory item %q", value))
						} else {
							seen[index/64] |= uint64(1) << (index % 64)
							unique++
						}
						if *action == "readdir-stat" {
							_, e := entry.Info()
							fail(e)
						}
						completed++
					}
					if err != nil {
						if err != io.EOF {
							fail(err)
						}
						break
					}
				}
				fail(f.Close())
				if unique != perDir {
					fail(fmt.Errorf("directory %s returned %d of %d unique files", dir, unique, perDir))
				}
			}
		}
		count.Store(completed)
	default:
		fmt.Fprintln(os.Stderr, "unknown action")
		os.Exit(2)
	}
	r.Seconds = time.Since(started).Seconds()
	r.Operations = count.Load()
	r.OpenEINTRRetries = openEINTRRetries.Load()
	r.OpsPerSecond = float64(r.Operations) / r.Seconds
	r.Errors = failures.Load()
	r.FirstError = firstErr
	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		r.P50NS = latencies[len(latencies)*50/100]
		r.P95NS = latencies[len(latencies)*95/100]
		r.P99NS = latencies[len(latencies)*99/100]
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		panic(err)
	}
	runtime.KeepAlive(latencies)
	if r.Errors != 0 {
		os.Exit(1)
	}
}
