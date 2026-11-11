//go:build ignore

// Compare durable Local and native-SPDK object operations. This does not measure
// FUSE or compression. It creates its output directory and uses only fresh keys.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/zeebo/xxh3"
	"golang.org/x/sys/unix"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(value string) error {
	*m = append(*m, value)
	return nil
}

func parallel(workers, count int, task func(int, int) error) error {
	var next atomic.Int64
	var group sync.WaitGroup
	errs := make(chan error, workers)
	for worker := range workers {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= count {
					return
				}
				if err := task(worker, i); err != nil {
					errs <- err
					return
				}
			}
		}(worker)
	}
	group.Wait()
	close(errs)
	var result error
	for err := range errs {
		result = errors.Join(result, err)
	}
	return result
}

func main() {
	output := flag.String("output", "", "new output directory; Local objects are created inside it")
	socket := flag.String("spdk-socket", "", "native SPDK Unix socket; empty selects Local")
	spdkPrefix := flag.String("spdk-prefix", "", "optional owned namespace within an existing SPDK store")
	sharedMembers := flag.Int("array-shared-members", 0, "benchmark Array over N logical prefixes sharing --spdk-socket (not independent devices)")
	identity := flag.String("spdk-expected-identity", "", "optional expected persistent SPDK store identity")
	connections := flag.Int("spdk-max-conns", 32, "bounded native connection pool")
	var arrayMembers multiFlag
	flag.Var(&arrayMembers, "array-member", "repeatable independent Local directory for an Array backend")
	var arraySockets multiFlag
	flag.Var(&arraySockets, "array-spdk-socket", "repeatable independent SPDK object socket for an Array backend; excludes array-member")
	arrayLevel := flag.String("array-level", "raid0", "Array level used with --array-member")
	arrayID := flag.String("array-id", "", "Array identity; defaults to the output directory name")
	arrayParallel := flag.Int("array-parallel", 8, "Array member fan-out limit")
	arrayTemp := flag.String("array-temp", "", "Array spool directory; defaults to output/temp")
	count := flag.Int("objects", 4096, "fresh objects per case")
	sizeMiB := flag.Int("object-mib", 4, "object size in MiB")
	concurrency := flag.String("concurrency", "1,8,32", "comma separated publisher/reader counts")
	runs := flag.Int("runs", 1, "repetitions using new keys")
	flag.Parse()
	if *output == "" || *count < 1 || *sizeMiB < 1 || *runs < 1 {
		panic("need output and positive sizes/runs")
	}
	if (*sharedMembers != 0 && (*sharedMembers < 2 || *sharedMembers > 256)) || (*spdkPrefix != "" && (*socket == "" || path.Clean(*spdkPrefix) != *spdkPrefix || strings.HasPrefix(*spdkPrefix, "/") || *spdkPrefix == "." || *spdkPrefix == ".." || strings.HasPrefix(*spdkPrefix, "../"))) {
		panic("need valid shared member count and a clean relative SPDK prefix")
	}
	root, err := filepath.Abs(*output)
	must(err)
	must(os.Mkdir(root, 0700))
	ctx := context.Background()
	var store backend.Backend
	var arrayConfig *backend.ArrayConfig
	var sharedArray map[string]any
	kind := "local"
	if *sharedMembers != 0 {
		if *socket == "" || *spdkPrefix == "" || len(arrayMembers)+len(arraySockets) > 0 {
			panic("shared Array needs --spdk-socket and an owned --spdk-prefix, without independent array members")
		}
		kind = "array-shared-spdk"
		client, e := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: *socket, MaxConns: *connections, ExpectedIdentity: *identity})
		must(e)
		defer func() { must(client.Close()) }()
		id := *arrayID
		if id == "" {
			id = filepath.Base(root)
		}
		temp := *arrayTemp
		if temp == "" {
			temp = filepath.Join(root, "temp")
		}
		must(os.MkdirAll(temp, 0700))
		options := backend.ArrayOptions{ID: id, Level: *arrayLevel, Parallel: *arrayParallel, TempDir: temp}
		var prefixes []string
		for i := range *sharedMembers {
			prefix := strings.TrimSuffix(*spdkPrefix, "/") + "/member" + strconv.Itoa(i)
			prefixes = append(prefixes, prefix)
			options.Members = append(options.Members, backend.ArrayMember{ID: fmt.Sprintf("member%d", i), Backend: backend.Prefix{Base: client, Prefix: prefix}})
		}
		store, err = backend.NewArray(ctx, options)
		sharedArray = map[string]any{"id": id, "level": *arrayLevel, "prefixes": prefixes, "parallel": *arrayParallel, "temp_dir": temp,
			"native_socket": *socket, "native_identity": client.StorageIdentity(), "shared_max_conns": *connections,
			"topology": "logical namespaces sharing one native service and failure domain; not independent SPDK leaves"}
	} else if len(arrayMembers)+len(arraySockets) > 0 {
		kind = "array"
		if *socket != "" || len(arrayMembers)+len(arraySockets) < 2 || (len(arrayMembers) > 0 && len(arraySockets) > 0) {
			panic("array backend needs at least two Local members or two SPDK sockets, without mixing them or --spdk-socket")
		}
		id := *arrayID
		if id == "" {
			id = filepath.Base(root)
		}
		config := backend.ArrayConfig{ID: id, Level: *arrayLevel, Parallel: *arrayParallel, TempDir: filepath.Join(root, "temp")}
		if *arrayTemp != "" {
			config.TempDir, err = filepath.Abs(*arrayTemp)
			must(err)
		}
		for index, path := range arrayMembers {
			absolute, err := filepath.Abs(path)
			must(err)
			config.Members = append(config.Members, backend.MemberConfig{ID: fmt.Sprintf("member%d", index), Type: "local", Path: absolute})
		}
		for index, path := range arraySockets {
			absolute, err := filepath.Abs(path)
			must(err)
			client, err := backend.NewSPDK(ctx, backend.SPDKConfig{Socket: absolute, MaxConns: *connections})
			must(err)
			identity := client.StorageIdentity()
			must(client.Close())
			config.Members = append(config.Members, backend.MemberConfig{ID: fmt.Sprintf("member%d", index), Type: "spdk", SPDK: backend.SPDKConfig{Socket: absolute, MaxConns: *connections, ExpectedIdentity: identity}})
		}
		store, err = config.Open(ctx)
		arrayConfig = &config
	} else if *socket == "" {
		store, err = backend.NewLocal(filepath.Join(root, "objects"))
	} else {
		kind = "spdk"
		store, err = backend.NewSPDK(ctx, backend.SPDKConfig{Socket: *socket, MaxConns: *connections, ExpectedIdentity: *identity})
		if err == nil && *spdkPrefix != "" {
			client := store.(io.Closer)
			defer func() { must(client.Close()) }()
			store = backend.Prefix{Base: store, Prefix: strings.TrimSuffix(*spdkPrefix, "/")}
		}
	}
	must(err)
	if closer, ok := store.(io.Closer); ok {
		defer func() { must(closer.Close()) }()
	}
	putter, ok := store.(backend.ImmutablePutter)
	if !ok {
		panic("immutable publication unavailable")
	}
	report := map[string]any{
		"kind": kind, "output": root, "argv": os.Args, "go_version": runtime.Version(),
		"gomaxprocs": runtime.GOMAXPROCS(0), "object_bytes": *sizeMiB << 20, "objects_per_case": *count,
		"started_utc":    time.Now().UTC().Format(time.RFC3339Nano),
		"dataset":        "deterministic random bytes per worker, reused across distinct object keys; no core deduplication",
		"write_boundary": "PutImmutable durable publication acknowledgement, includes native transport CRC32C when SPDK",
		"read_boundary":  "Get plus full XXH3-128 verification and Close; Local page eviction requested per object, disk counters retained",
	}
	if id, ok := store.(interface{ StorageIdentity() string }); ok {
		report["storage_identity"] = id.StorageIdentity()
	}
	if arrayConfig != nil {
		report["array"] = arrayConfig
		report["write_boundary"] = "Array PutImmutable: SHA-256 spool, durable leaf part and commit record publication; SPDK leaves additionally include CSP1 CRC32C"
		report["read_boundary"] = "Array Get: full leaf read, SHA-256 verified spool, full XXH3-128 verification and Close; file fadvise only for Local members"
	}
	if sharedArray != nil {
		report["shared_array"] = sharedArray
		report["write_boundary"] = "Array SHA-256 spool, durable part and commit publication through one shared native service with CSP1 CRC32C"
		report["read_boundary"] = "Array full leaf read and SHA-256 verified spool, full XXH3-128 verification and Close"
	}
	if *spdkPrefix != "" {
		report["spdk_prefix"] = *spdkPrefix
	}
	save := func() {
		b, e := json.MarshalIndent(report, "", "  ")
		must(e)
		must(os.WriteFile(filepath.Join(root, "report.json"), append(b, '\n'), 0600))
	}
	must(os.WriteFile(filepath.Join(root, "owner.json"), []byte(`{"kind":"compactfs-native-backend-benchmark-v1"}`), 0600))
	executable, err := os.Executable()
	must(err)
	image, err := os.ReadFile(executable)
	must(err)
	report["binary_sha256"] = fmt.Sprintf("%x", sha256.Sum256(image))
	report["completed"] = false
	save()
	defer func() {
		if failure := recover(); failure != nil {
			report["failure"] = fmt.Sprint(failure)
			save()
			panic(failure)
		}
	}()
	var cases []map[string]any
	for _, field := range strings.Split(*concurrency, ",") {
		workers, e := strconv.Atoi(field)
		must(e)
		if workers < 1 {
			panic("nonpositive concurrency")
		}
		payloads := make([][]byte, workers)
		digests := make([]xxh3.Uint128, workers)
		for i := range workers {
			payloads[i] = make([]byte, *sizeMiB<<20)
			generator := rand.NewChaCha8([32]byte{42, byte(i), byte(i >> 8)})
			_, e = generator.Read(payloads[i])
			must(e)
			digests[i] = xxh3.Hash128(payloads[i])
		}
		owners := make([]int, *count)
		for repeat := range *runs {
			prefix := fmt.Sprintf("bench/%d-%d/%d/", os.Getpid(), time.Now().UnixNano(), repeat)
			key := func(i int) string { return fmt.Sprintf("%s%08x", prefix, i) }
			diskBefore, e := os.ReadFile("/proc/diskstats")
			must(e)
			started := time.Now()
			must(parallel(workers, *count, func(worker, i int) error {
				owners[i] = worker
				data := payloads[worker]
				return putter.PutImmutable(ctx, key(i), bytes.NewReader(data), int64(len(data)))
			}))
			writeSeconds := time.Since(started).Seconds()
			diskWritten, e := os.ReadFile("/proc/diskstats")
			must(e)
			evicted := 0
			if opener, ok := store.(backend.FileOpener); ok && kind == "local" {
				for i := range *count {
					f, e := opener.OpenFile(ctx, key(i))
					must(e)
					e = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
					must(errors.Join(e, f.Close()))
					evicted++
				}
			} else if kind == "array" {
				for _, member := range arrayMembers {
					e := filepath.Walk(member, func(path string, info os.FileInfo, err error) error {
						if err != nil || info.IsDir() {
							return err
						}
						f, err := os.Open(path)
						if err != nil {
							return err
						}
						err = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
						return errors.Join(err, f.Close())
					})
					must(e)
					evicted++
				}
			}
			started = time.Now()
			must(parallel(workers, *count, func(worker, i int) error {
				r, e := store.Get(ctx, key(i))
				if e != nil {
					return e
				}
				h := xxh3.New()
				n, e := io.Copy(h, r)
				e = errors.Join(e, r.Close())
				if e != nil {
					return e
				}
				if n != int64(*sizeMiB<<20) || h.Sum128() != digests[owners[i]] {
					return fmt.Errorf("verification failed: %s bytes=%d", key(i), n)
				}
				return nil
			}))
			readSeconds := time.Since(started).Seconds()
			diskRead, e := os.ReadFile("/proc/diskstats")
			must(e)
			item := map[string]any{"concurrency": workers, "repeat": repeat + 1, "prefix": prefix,
				"write_seconds": writeSeconds, "write_mib_s": float64(*count**sizeMiB) / writeSeconds,
				"verified_read_seconds": readSeconds, "verified_read_mib_s": float64(*count**sizeMiB) / readSeconds,
				"verified_objects": *count, "local_fadvise_dontneed_objects": evicted,
				"diskstats_before": string(diskBefore), "diskstats_after_write": string(diskWritten), "diskstats_after_read": string(diskRead)}
			cases = append(cases, item)
			report["cases"] = cases
			save()
			fmt.Printf("%s c%d r%d: durable write %.2f MiB/s, verified read %.2f MiB/s (%d objects)\n", kind, workers, repeat+1, item["write_mib_s"], item["verified_read_mib_s"], *count)
		}
	}
	report["completed"] = true
	save()
}
