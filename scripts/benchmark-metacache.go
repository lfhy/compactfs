//go:build ignore

// Read-only experiment on an owned, immutable benchmark dataset. These L1
// adapters intentionally are NOT connected to mutable filesystem operations.
// Build with a temporary -modfile; cache libraries are not runtime dependencies.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coocood/freecache"
	"github.com/dgraph-io/ristretto/v2"
	"github.com/lfhy/compactfs/fs/meta"
	pm "github.com/lfhy/compactfs/fs/meta/pebble"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// Encode the complete Attr, including kind, permissions and timestamps. Caching
// just a synthetic inode ID would understate real attribute-cache memory cost.
func encode(a pm.Attr) []byte {
	b := make([]byte, 72)
	for i, v := range []uint64{a.Inode, a.Parent, a.Size, uint64(a.Atime), uint64(a.Mtime), uint64(a.Ctime)} {
		binary.BigEndian.PutUint64(b[i*8:], v)
	}
	for i, v := range []uint32{a.Mode, a.UID, a.GID, a.Nlink} {
		binary.BigEndian.PutUint32(b[48+i*4:], v)
	}
	b[64] = byte(a.Kind)
	return b
}

func decode(b []byte) pm.Attr {
	return pm.Attr{Inode: binary.BigEndian.Uint64(b), Parent: binary.BigEndian.Uint64(b[8:]), Size: binary.BigEndian.Uint64(b[16:]),
		Atime: int64(binary.BigEndian.Uint64(b[24:])), Mtime: int64(binary.BigEndian.Uint64(b[32:])), Ctime: int64(binary.BigEndian.Uint64(b[40:])),
		Mode: binary.BigEndian.Uint32(b[48:]), UID: binary.BigEndian.Uint32(b[52:]), GID: binary.BigEndian.Uint32(b[56:]), Nlink: binary.BigEndian.Uint32(b[60:]), Kind: meta.Kind(b[64])}
}

func memory() map[string]uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	r := map[string]uint64{"heap_alloc": m.HeapAlloc, "heap_objects": m.HeapObjects, "total_alloc": m.TotalAlloc,
		"num_gc": uint64(m.NumGC), "pause_total_ns": m.PauseTotalNs}
	b, err := os.ReadFile("/proc/self/status")
	must(err)
	for line := range strings.SplitSeq(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) > 1 && (f[0] == "VmRSS:" || f[0] == "VmHWM:") {
			n, err := strconv.ParseUint(f[1], 10, 64)
			must(err)
			r[f[0]] = n
		}
	}
	return r
}

func main() {
	directory := flag.String("directory", "", "owned Pebble dataset from benchmark-metastore.go")
	kind := flag.String("l1", "none", "none, freecache, or ristretto")
	pbBytes := flag.Int64("pebble-cache-bytes", 64<<20, "block cache capacity")
	l1Bytes := flag.Int64("l1-bytes", 64<<20, "L1 value/main-buffer budget; not total RSS")
	parallel := flag.Int("concurrency", 1, "query workers")
	operations := flag.Int("operations", 1000000, "random requests per round")
	rounds := flag.Int("rounds", 3, "different random requests each round; no fixed hot-repeat shortcut")
	flag.Parse()
	if *parallel < 1 || *operations < 1 || *rounds < 1 || *l1Bytes < 1024 {
		panic("positive workers, operations, rounds and cache required")
	}
	var data struct {
		Owner, Engine      string
		Files, Directories int
	}
	b, err := os.ReadFile(filepath.Join(*directory, "dataset.json"))
	must(err)
	must(json.Unmarshal(b, &data))
	if data.Owner != "compactfs metadata benchmark v1" || data.Engine != "pebble" || data.Files < 1 {
		panic("dataset ownership mismatch")
	}
	s, err := pm.Open(filepath.Join(*directory, "pebble"), pm.Options{CacheBytes: *pbBytes})
	must(err)
	defer s.Close()
	get := func(ino uint64) (pm.Attr, bool) { return pm.Attr{}, false }
	set := func(ino uint64, a pm.Attr) bool { return true }
	wait := func() {}
	var cacheMetrics func() any
	switch *kind {
	case "none":
	case "freecache":
		c := freecache.NewCache(int(*l1Bytes))
		get = func(ino uint64) (pm.Attr, bool) {
			var key [8]byte
			binary.BigEndian.PutUint64(key[:], ino)
			value, err := c.Get(key[:]) // normal Get copies the compact value
			if err != nil {
				return pm.Attr{}, false
			}
			return decode(value), true
		}
		set = func(ino uint64, a pm.Attr) bool {
			var key [8]byte
			binary.BigEndian.PutUint64(key[:], ino)
			must(c.Set(key[:], encode(a), 0))
			return true
		}
		cacheMetrics = func() any {
			return map[string]any{"entries": c.EntryCount(), "hits": c.HitCount(), "misses": c.MissCount()}
		}
	case "ristretto":
		c, err := ristretto.NewCache(&ristretto.Config[uint64, pm.Attr]{
			NumCounters: max(1000, *l1Bytes/144*10), MaxCost: *l1Bytes, BufferItems: 64, Metrics: true,
		})
		must(err)
		defer c.Close()
		get, wait = c.Get, c.Wait
		set = func(ino uint64, a pm.Attr) bool { return c.Set(ino, a, 80) }
		cacheMetrics = func() any {
			return map[string]any{"hits": c.Metrics.Hits(), "misses": c.Metrics.Misses(),
				"sets_dropped": c.Metrics.SetsDropped(), "sets_rejected": c.Metrics.SetsRejected(),
				"remaining_cost": c.RemainingCost()}
		}
	default:
		panic("unknown L1")
	}
	result := map[string]any{"l1": *kind, "pebble_cache_bytes": *pbBytes, "l1_budget_bytes": *l1Bytes,
		"files": data.Files, "concurrency": *parallel, "notes": "Read-only Attr experiment; no mutable-cache coherence implied. Host page cache warm."}
	var reports []any
	ctx := context.Background()
	for round := 0; round < *rounds; round++ {
		before, dbBefore := memory(), func() any { m, err := s.Metrics(); must(err); return m.BlockCache }()
		var hits, misses, drops atomic.Uint64
		latency := make([]int64, *operations)
		started := time.Now()
		var wg sync.WaitGroup
		for worker := 0; worker < *parallel; worker++ {
			wg.Go(func() {
				state := uint64(20261104 + worker + round*100003)
				var localHits, localMisses, localDrops uint64
				for i := worker; i < *operations; i += *parallel {
					state = state*6364136223846793005 + 1442695040888963407
					ino := uint64(2+data.Directories) + (state>>16)%uint64(data.Files)
					t := time.Now()
					a, ok := get(ino)
					if ok {
						localHits++
					} else {
						localMisses++
						var err error
						a, err = s.GetAttr(ctx, ino)
						must(err)
						if !set(ino, a) {
							localDrops++
						}
					}
					latency[i] = time.Since(t).Nanoseconds()
					if a.Inode != ino || a.Kind != meta.KindFile || a.Nlink != 1 || a.Mode != 0644 {
						panic("incorrect cached attributes")
					}
				}
				hits.Add(localHits)
				misses.Add(localMisses)
				drops.Add(localDrops)
			})
		}
		wg.Wait()
		wait() // include outstanding asynchronous admission work
		seconds := time.Since(started).Seconds()
		runtime.GC()
		m, err := s.Metrics()
		must(err)
		r := map[string]any{"round": round, "operations": *operations, "seconds": seconds, "ops_per_second": float64(*operations) / seconds,
			"hits": hits.Load(), "misses": misses.Load(), "set_queue_drops": drops.Load(), "before_memory": before,
			"retained_memory": memory(), "block_cache_before": dbBefore, "block_cache_after": m.BlockCache}
		if cacheMetrics != nil {
			r["l1_metrics"] = cacheMetrics()
		}
		sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
		r["p50_ns"], r["p95_ns"], r["p99_ns"] = latency[len(latency)/2], latency[len(latency)*95/100], latency[len(latency)*99/100]
		reports = append(reports, r)
		runtime.KeepAlive(latency)
	}
	result["rounds"] = reports
	must(json.NewEncoder(os.Stdout).Encode(result))
	fmt.Fprintln(os.Stderr, "verified cached attribute identities, kinds, modes and link counts")
}
