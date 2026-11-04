//go:build ignore

// Independent metadata API benchmark. Filesystem syscall results are measured
// separately by benchmark-metadata.go; these numbers are not FUSE throughput.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	pm "github.com/lfhy/compactfs/fs/meta/pebble"
)

type dataset struct {
	Owner       string `json:"owner"`
	Engine      string `json:"engine"`
	Files       int    `json:"files"`
	Directories int    `json:"directories"`
}

type item struct {
	name  string
	inode uint64
}

type api struct {
	create  func(uint64, string, meta.Kind) (uint64, error)
	attr    func(uint64) (uint64, error)
	lookup  func(uint64, string) (uint64, error)
	page    func(uint64, string) ([]item, error)
	sync    func() error
	flush   func() error
	close   func() error
	metrics func() any
}

func open(directory, engine string, noSync bool, cacheBytes int64) (*api, error) {
	ctx := context.Background()
	if engine == "pebble" {
		s, err := pm.Open(filepath.Join(directory, "pebble"), pm.Options{NoSync: noSync, CacheBytes: cacheBytes})
		if err != nil {
			return nil, err
		}
		return &api{
			create: func(p uint64, n string, k meta.Kind) (uint64, error) {
				a, err := s.Create(ctx, p, n, pm.Attr{Kind: k, Mode: 0644})
				return a.Inode, err
			},
			attr: func(ino uint64) (uint64, error) { a, err := s.GetAttr(ctx, ino); return a.Inode, err },
			lookup: func(p uint64, n string) (uint64, error) {
				a, err := s.Lookup(ctx, p, n)
				return a.Inode, err
			},
			page: func(p uint64, cursor string) ([]item, error) {
				page, err := s.ReadDir(ctx, p, cursor, 256)
				items := make([]item, len(page))
				for i, e := range page {
					items[i] = item{e.Name, e.Attr.Inode}
				}
				return items, err
			},
			sync: func() error { return s.Sync(ctx) }, flush: func() error { return s.Flush(ctx) }, close: s.Close,
			metrics: func() any {
				m, err := s.Metrics()
				must(err)
				return map[string]any{"block_cache": m.BlockCache, "memtable": m.MemTable,
					"wal": m.WAL, "disk_space_bytes": m.DiskSpaceUsage(), "read_amplification": m.ReadAmp(),
					"snapshots": m.Snapshots.Count}
			},
		}, nil
	}
	if engine != "namespace" {
		return nil, fmt.Errorf("unknown engine %s", engine)
	}
	policy := meta.SyncAlways
	if noSync {
		policy = meta.SyncNever
	}
	e, err := meta.OpenBolt(filepath.Join(directory, "metadata.db"), meta.BoltOptions{SyncPolicy: policy})
	if err != nil {
		return nil, err
	}
	n, err := meta.OpenNamespace(ctx, e)
	if err != nil {
		_ = e.Close()
		return nil, err
	}
	return &api{
		create: func(p uint64, name string, k meta.Kind) (uint64, error) {
			a, err := n.Create(ctx, p, name, k, 0644, 0, 0)
			if err == nil && !noSync {
				err = e.Sync(ctx) // Namespace otherwise acknowledges queue acceptance
			}
			return a.Inode, err
		},
		attr: func(ino uint64) (uint64, error) { a, _, err := n.GetChunk(ino, -1); return a.Inode, err },
		lookup: func(p uint64, name string) (uint64, error) {
			a, err := n.LookupAttr(p, name)
			return a.Inode, err
		},
		page: func(p uint64, cursor string) ([]item, error) {
			page, err := n.ReadDirPage(ctx, p, cursor, 256)
			items := make([]item, len(page))
			for i, e := range page {
				items[i] = item{e.Name, e.Inode}
			}
			return items, err
		},
		sync: func() error { return e.Sync(ctx) }, flush: func() error { return e.Sync(ctx) }, close: e.Close,
		metrics: func() any { return map[string]any{"full_namespace_resident": true} },
	}, nil
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func memory() map[string]uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	r := map[string]uint64{"heap_alloc": m.HeapAlloc, "heap_objects": m.HeapObjects,
		"total_alloc": m.TotalAlloc, "num_gc": uint64(m.NumGC), "pause_total_ns": m.PauseTotalNs}
	for path, wanted := range map[string]map[string]string{
		"/proc/self/status": {"VmRSS:": "rss_kib", "VmHWM:": "max_rss_kib"},
		"/proc/self/io":     {"read_bytes:": "physical_read_bytes", "rchar:": "read_syscall_bytes"},
	} {
		data, err := os.ReadFile(path)
		must(err)
		for line := range strings.SplitSeq(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 1 && wanted[fields[0]] != "" {
				value, err := strconv.ParseUint(fields[1], 10, 64)
				must(err)
				r[wanted[fields[0]]] = value
			}
		}
	}
	return r
}

func main() {
	action := flag.String("action", "query", "seed (new workspace) or query (owned dataset)")
	directory := flag.String("directory", "", "isolated workspace on /data1")
	engine := flag.String("engine", "pebble", "pebble or namespace (current RAM index + bbolt)")
	files := flag.Int("files", 1000000, "seed file count")
	dirs := flag.Int("directories", 1, "seed directory count")
	window := flag.Int("window", 0, "query first N files; zero selects entire dataset")
	noSync := flag.Bool("no-sync", false, "seed writes use explicit final Sync durability boundary")
	cache := flag.Int64("cache-bytes", 64<<20, "Pebble block cache capacity")
	operation := flag.String("operation", "attr", "attr, lookup, or readdir")
	concurrency := flag.Int("concurrency", 1, "query worker count")
	operations := flag.Int("operations", 200000, "random queries per round")
	rounds := flag.Int("rounds", 2, "first pass after reopen, then repeated same requests")
	flag.Parse()
	if *directory == "" || *files < 1 || *dirs < 1 || *files%*dirs != 0 || *concurrency < 1 || *operations < 1 || *rounds < 1 {
		must(errors.New("directory required; positive sizes; files divisible by directories"))
	}
	data := dataset{Owner: "compactfs metadata benchmark v1", Engine: *engine, Files: *files, Directories: *dirs}
	marker := filepath.Join(*directory, "dataset.json")
	if *action == "seed" {
		must(os.Mkdir(*directory, 0700)) // refuse an existing volume
	} else if *action == "query" {
		encoded, err := os.ReadFile(marker)
		must(err)
		var saved dataset
		must(json.Unmarshal(encoded, &saved))
		if saved.Owner != data.Owner || saved.Engine != *engine {
			must(errors.New("benchmark dataset ownership/engine mismatch"))
		}
		data = saved
	} else {
		must(errors.New("unknown action"))
	}
	started := time.Now()
	a, err := open(*directory, *engine, *noSync, *cache)
	must(err)
	defer func() { must(a.close()) }()
	openSeconds := time.Since(started).Seconds()
	parents := make([]uint64, data.Directories)
	if *action == "seed" {
		started = time.Now()
		for i := range parents {
			parents[i], err = a.create(1, fmt.Sprintf("d%06d", i), meta.KindDirectory)
			must(err)
		}
		for i := 0; i < data.Files; i++ {
			perDir := data.Files / data.Directories
			_, err := a.create(parents[i/perDir], fmt.Sprintf("f%09d", i%perDir), meta.KindFile)
			must(err)
		}
		accepted := time.Since(started).Seconds()
		must(a.sync())
		durable := time.Since(started).Seconds()
		must(a.flush())
		encoded, err := json.Marshal(data)
		must(err)
		must(os.WriteFile(marker, encoded, 0600))
		must(json.NewEncoder(os.Stdout).Encode(map[string]any{"dataset": data, "no_sync": *noSync,
			"accepted_seconds": accepted, "synced_seconds": durable, "flushed_seconds": time.Since(started).Seconds(),
			"memory": memory(), "database": a.metrics()}))
		return
	}
	for i := range parents {
		parents[i], err = a.lookup(1, fmt.Sprintf("d%06d", i))
		must(err)
	}
	queryFiles := data.Files
	if *window > 0 && *window < queryFiles {
		queryFiles = *window
	}
	runtime.GC()
	result := map[string]any{"dataset": data, "query_files": queryFiles, "operation": *operation,
		"concurrency": *concurrency, "open_seconds": openSeconds, "opened_memory": memory(),
		"cache_bytes": *cache, "notes": "Independent API, not FUSE. Fresh process/block cache; host page cache not dropped."}
	var results []any
	for round := 0; round < *rounds; round++ {
		before, dbBefore := memory(), a.metrics()
		latencies := make([]int64, *operations)
		var failed error
		var errMu sync.Mutex
		fail := func(err error) {
			if err != nil {
				errMu.Lock()
				if failed == nil {
					failed = err
				}
				errMu.Unlock()
			}
		}
		count := 0
		started = time.Now()
		if *operation == "readdir" {
			latencies = nil
			perDir := data.Files / data.Directories
			for _, parent := range parents {
				cursor := ""
				seen := make([]uint64, (perDir+63)/64)
				unique := 0
				for {
					page, err := a.page(parent, cursor)
					must(err)
					if len(page) == 0 {
						break
					}
					for _, e := range page {
						if len(e.name) != 10 || e.name[0] != 'f' {
							must(errors.New("unexpected directory name"))
						}
						index, err := strconv.ParseUint(e.name[1:], 10, 64)
						must(err)
						if index >= uint64(perDir) || seen[index/64]&(uint64(1)<<(index%64)) != 0 {
							must(errors.New("duplicate or invalid directory name"))
						}
						seen[index/64] |= uint64(1) << (index % 64)
						unique++
					}
					count += len(page)
					cursor = page[len(page)-1].name
				}
				if unique != perDir {
					must(fmt.Errorf("lost entries: %d/%d", unique, perDir))
				}
			}
		} else {
			if *operation != "attr" && *operation != "lookup" {
				must(errors.New("unknown operation"))
			}
			var wg sync.WaitGroup
			for w := 0; w < *concurrency; w++ {
				wg.Go(func() {
					state := uint64(20261104 + w)
					perDir := data.Files / data.Directories
					for i := w; i < *operations; i += *concurrency {
						state = state*6364136223846793005 + 1442695040888963407
						index := int((state >> 16) % uint64(queryFiles))
						wantInode := uint64(2 + data.Directories + index)
						var inode uint64
						var err error
						name := fmt.Sprintf("f%09d", index%perDir)
						t := time.Now()
						if *operation == "attr" {
							inode, err = a.attr(wantInode)
						} else {
							inode, err = a.lookup(parents[index/perDir], name)
						}
						latencies[i] = time.Since(t).Nanoseconds()
						if err == nil && inode != wantInode {
							err = fmt.Errorf("wrong inode %d instead of %d", inode, wantInode)
						}
						fail(err)
					}
				})
			}
			wg.Wait()
			count = *operations
		}
		seconds := time.Since(started).Seconds()
		must(failed)
		runtime.GC() // retained heap, not all dead requests since the last cycle
		r := map[string]any{"round": round, "operations": count, "seconds": seconds, "ops_per_second": float64(count) / seconds,
			"before_memory": before, "retained_memory": memory(), "database_before": dbBefore, "database_after": a.metrics()}
		if len(latencies) > 0 {
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			r["p50_ns"], r["p95_ns"], r["p99_ns"] = latencies[len(latencies)/2], latencies[len(latencies)*95/100], latencies[len(latencies)*99/100]
		}
		results = append(results, r)
		runtime.KeepAlive(latencies)
	}
	result["rounds"] = results
	must(json.NewEncoder(os.Stdout).Encode(result))
}
