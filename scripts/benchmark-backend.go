//go:build ignore

// Measure the real Local immutable-object publication contract, with file and
// directory sync. This is neither direct block I/O nor compactfs/FUSE throughput.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	directory := flag.String("directory", "", "new nonexistent test directory")
	objects := flag.Int("objects", 1024, "unique objects per case")
	objectMiB := flag.Int("object-mib", 4, "object payload size in MiB")
	runs := flag.Int("runs", 3, "repetitions, each writes new objects")
	concurrency := flag.String("concurrency", "1,8,32", "concurrent object publishers")
	flag.Parse()
	if *directory == "" || *objects < 1 || *objectMiB < 1 || *runs < 1 {
		panic("need new directory and positive objects/object-mib/runs")
	}
	var workers []int
	for _, value := range strings.Split(*concurrency, ",") {
		n, err := strconv.Atoi(value)
		must(err)
		if n < 1 {
			panic("concurrency must be positive")
		}
		workers = append(workers, n)
	}
	root, err := filepath.Abs(*directory)
	must(err)
	must(os.Mkdir(root, 0o700))
	must(os.WriteFile(filepath.Join(root, "owner.json"), []byte(`{"kind":"compactfs-local-backend-benchmark-v1"}`), 0o600))
	payload := make([]byte, *objectMiB<<20)
	for i := range payload {
		payload[i] = byte((i*17 + i/251) % 256)
	}
	digest := sha256.Sum256(payload)
	report := map[string]any{
		"started_utc": time.Now().UTC().Format(time.RFC3339), "root": root,
		"command": os.Args, "go_version": runtime.Version(), "gomaxprocs": runtime.GOMAXPROCS(0),
		"objects": *objects, "object_bytes": len(payload), "runs": *runs,
		"payload_sha256": hex.EncodeToString(digest[:]),
		"boundary":       "Local.PutImmutable returns after file sync, atomic link publication and directory sync; no compression/dedup/hash in timed loop",
	}
	var cases []map[string]any
	ctx := context.Background()
	for _, count := range workers {
		for repeat := 1; repeat <= *runs; repeat++ {
			path := filepath.Join(root, fmt.Sprintf("c%d-r%d", count, repeat))
			store, err := backend.NewLocal(path)
			must(err)
			var next atomic.Int64
			var group sync.WaitGroup
			errors := make(chan error, count)
			started := time.Now()
			for range count {
				group.Add(1)
				go func() {
					defer group.Done()
					for {
						index := int(next.Add(1) - 1)
						if index >= *objects {
							return
						}
						key := fmt.Sprintf("chunks/%02x/%08x", index%256, index)
						if err := store.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
							errors <- err
							return
						}
					}
				}()
			}
			group.Wait()
			elapsed := time.Since(started)
			close(errors)
			for err := range errors {
				must(err)
			}
			// Read and hash every committed object outside the timed interval.
			for index := range *objects {
				key := fmt.Sprintf("chunks/%02x/%08x", index%256, index)
				r, err := store.Get(ctx, key)
				must(err)
				h := sha256.New()
				n, err := io.Copy(h, r)
				must(err)
				must(r.Close())
				if n != int64(len(payload)) || !bytes.Equal(h.Sum(nil), digest[:]) {
					panic("object verification failed: " + key)
				}
			}
			result := map[string]any{"concurrency": count, "repeat": repeat,
				"seconds": elapsed.Seconds(), "mib_per_second": float64(*objects) * float64(*objectMiB) / elapsed.Seconds(),
				"verified_objects": *objects}
			cases = append(cases, result)
			report["cases"] = cases
			encoded, err := json.MarshalIndent(report, "", "  ")
			must(err)
			must(os.WriteFile(filepath.Join(root, "report.json"), append(encoded, '\n'), 0o600))
			fmt.Printf("c%d-r%d: %.2f MiB/s, %d objects verified\n", count, repeat, result["mib_per_second"], *objects)
		}
	}
}
