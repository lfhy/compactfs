//go:build linux

package files

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

const rawFirstBenchRootEnv = "CPFS_RAW_FIRST_BENCH_ROOT"

// BenchmarkRawFirstVsSyncGzipWriteDisk compares only the foreground direct
// write confirmation. Both lanes use three Local Data replicas and the same
// gzip codec; raw-first stores the raw representation first and waits for a
// separate worker only after the timer stops. Set the root to an isolated
// directory on disk2 or disk4 and set TMPDIR below it so placement, metadata,
// Data and Go temporary files stay in the same benchmark sandbox.
//
// This is same-host HTTP/RF3 evidence, not a cross-host or formal throughput
// qualification. Use a fixed count (for example -benchtime=10x) so the run
// cannot silently create more than the one-million-object benchmark ceiling.
func BenchmarkRawFirstVsSyncGzipWriteDisk(b *testing.B) {
	root := rawFirstBenchRoot(b)
	payloadSize := 64 << 10
	for _, mode := range []string{"sync-gzip", "raw-first-gzip"} {
		b.Run(mode, func(b *testing.B) {
			fixtureRoot, err := os.MkdirTemp(root, mode+"-")
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = os.RemoveAll(fixtureRoot) })
			var configure func(*ServerConfig)
			if mode == "raw-first-gzip" {
				configure = func(cfg *ServerConfig) {
					cfg.Compactor = rawFirstBenchCompactor(b, cfg)
				}
			}
			f := newRawFirstBenchFixture(b, fixtureRoot, configure)
			file, err := f.client.CreateData(context.Background(), 1, mode, 0600)
			if err != nil {
				b.Fatal(err)
			}
			body := make([]byte, payloadSize)
			const pattern = "compactfs raw-first benchmark payload "
			for i := range body {
				body[i] = pattern[i%len(pattern)]
			}
			chunkSize := int64(f.client.ChunkSize())
			b.SetBytes(int64(payloadSize))
			b.ReportAllocs()
			b.ResetTimer()
			writeStart := time.Now()
			for i := 0; i < b.N; i++ {
				binary.LittleEndian.PutUint64(body[:8], uint64(i+1))
				if n, err := file.WriteAt(context.Background(), body, int64(i)*chunkSize); err != nil || n != len(body) {
					b.Fatalf("write %d n=%d err=%v", i, n, err)
				}
			}
			writeElapsed := time.Since(writeStart)
			b.StopTimer()
			b.ReportMetric(float64(writeElapsed.Nanoseconds())/float64(b.N), "confirm-ns/op")

			drainStart := time.Now()
			if mode == "raw-first-gzip" {
				waitRawFirstBenchDrain(b, f, file.Inode(), b.N)
				drainElapsed := time.Since(drainStart)
				b.ReportMetric(float64(drainElapsed.Nanoseconds())/float64(b.N), "drain-ns/op")
			}
			if err := file.Close(context.Background()); err != nil {
				b.Fatal(err)
			}
		})
	}
}

// BenchmarkRawFirstVsSyncGzipWriteDiskConcurrent keeps the same per-write
// confirmation contract while varying independent direct writers. The bytes
// metric is aggregate payload per benchmark round; confirm/drain metrics stay
// per individual write. It is still same-host HTTP/RF3 evidence, so a result
// above the link rate would indicate a harness mistake rather than a claim.
func BenchmarkRawFirstVsSyncGzipWriteDiskConcurrent(b *testing.B) {
	root := rawFirstBenchRoot(b)
	for _, writers := range []int{1, 8, 32} {
		for _, mode := range []string{"sync-gzip", "raw-first-gzip"} {
			b.Run(fmt.Sprintf("writers=%d/%s", writers, mode), func(b *testing.B) {
				runRawFirstBenchConcurrent(b, root, mode, writers)
			})
		}
	}
}

func runRawFirstBenchConcurrent(b *testing.B, root, mode string, writers int) {
	b.Helper()
	fixtureRoot, err := os.MkdirTemp(root, mode+"-concurrent-")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = os.RemoveAll(fixtureRoot) })
	var configure func(*ServerConfig)
	if mode == "raw-first-gzip" {
		configure = func(cfg *ServerConfig) {
			cfg.Compactor = rawFirstBenchCompactor(b, cfg)
		}
	}
	f := newRawFirstBenchFixture(b, fixtureRoot, configure)
	files := make([]*File, writers)
	const payloadSize = 64 << 10
	for writer := range files {
		created, err := f.client.CreateData(context.Background(), 1, fmt.Sprintf("%s-%d", mode, writer), 0)
		if err != nil {
			b.Fatalf("create writer %d: %v", writer, err)
		}
		var ok bool
		files[writer], ok = created.(*File)
		if !ok {
			b.Fatalf("writer %d returned %T, want *File", writer, created)
		}
	}
	chunkSize := int64(f.client.ChunkSize())
	b.SetBytes(int64(payloadSize * writers))
	b.ReportAllocs()
	b.ResetTimer()
	writeStart := time.Now()
	errs := make(chan error, writers)
	var group sync.WaitGroup
	for writer, file := range files {
		group.Add(1)
		go func(writer int, file *File) {
			defer group.Done()
			body := make([]byte, payloadSize)
			const pattern = "compactfs concurrent raw-first benchmark payload "
			for i := range body {
				body[i] = pattern[i%len(pattern)]
			}
			for i := 0; i < b.N; i++ {
				binary.LittleEndian.PutUint64(body[:8], uint64(writer)<<32|uint64(i+1))
				if n, err := file.WriteAt(context.Background(), body, int64(i)*chunkSize); err != nil || n != len(body) {
					errs <- fmt.Errorf("writer %d write %d n=%d: %w", writer, i, n, err)
					return
				}
			}
		}(writer, file)
	}
	group.Wait()
	close(errs)
	writeElapsed := time.Since(writeStart)
	b.StopTimer()
	for err := range errs {
		b.Fatal(err)
	}
	operations := float64(b.N * writers)
	b.ReportMetric(float64(writeElapsed.Nanoseconds())/operations, "confirm-ns/op")
	drainStart := time.Now()
	if mode == "raw-first-gzip" {
		for _, file := range files {
			waitRawFirstBenchDrain(b, f, file.Inode(), b.N)
		}
		drainElapsed := time.Since(drainStart)
		b.ReportMetric(float64(drainElapsed.Nanoseconds())/operations, "drain-ns/op")
	}
	for _, file := range files {
		if err := file.Close(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}

func rawFirstBenchRoot(b *testing.B) string {
	b.Helper()
	root := os.Getenv(rawFirstBenchRootEnv)
	if root == "" {
		b.Skip("set CPFS_RAW_FIRST_BENCH_ROOT to an isolated disk2 or disk4 directory")
	}
	root = filepath.Clean(root)
	allowed := false
	for _, disk := range []string{"/srv/compactfs-xfs/disk2", "/srv/compactfs-xfs/disk4"} {
		if strings.HasPrefix(root, disk+string(os.PathSeparator)) {
			allowed = true
		}
	}
	if !filepath.IsAbs(root) || root == "/" || strings.HasPrefix(root, "/data1") || !allowed {
		b.Fatalf("refusing unsafe benchmark root %q", root)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		b.Fatal(err)
	}
	return root
}

func newRawFirstBenchFixture(b testing.TB, root string, configure func(*ServerConfig)) *directFixture {
	b.Helper()
	return newDirectFixtureWithDataAtRoot(b, root, false, configure, nil, func(tb testing.TB, node string) backend.Backend {
		tb.Helper()
		dir, err := os.MkdirTemp(root, "data-"+node+"-")
		if err != nil {
			tb.Fatalf("create local Data root for %s: %v", node, err)
		}
		tb.Cleanup(func() { _ = os.RemoveAll(dir) })
		local, err := backend.NewLocal(dir)
		if err != nil {
			tb.Fatalf("open local Data backend for %s: %v", node, err)
		}
		return local
	}, nil, "gzip")
}

func rawFirstBenchCompactor(b testing.TB, cfg *ServerConfig) *AsyncCompactor {
	b.Helper()
	namespaceAccess, ok := cfg.FileSystem.(interface{ Namespace() *meta.Namespace })
	if !ok {
		b.Fatal("benchmark filesystem does not expose namespace")
	}
	encoder, err := chunk.CPUCodec("gzip")
	if err != nil {
		b.Fatal(err)
	}
	worker, err := NewAsyncCompactor(AsyncCompactorConfig{
		Namespace:  namespaceAccess.Namespace(),
		Placement:  cfg.Store,
		Codec:      encoder,
		Workers:    2,
		QueueDepth: 256,
		ScanLimit:  4096,
		// Keep the queue bounded while avoiding a tight recovery scan that would
		// compete with the foreground path. Dropped hints are still recovered
		// before the two-minute drain deadline.
		ScanInterval: 250 * time.Millisecond,
	})
	if err != nil {
		b.Fatal(err)
	}
	return worker
}

func waitRawFirstBenchDrain(b testing.TB, f *directFixture, inode uint64, want int) {
	b.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		entry := f.core.Namespace().Snapshot().Entries[inode]
		if len(entry.Chunks) == want {
			compacted := true
			for _, ref := range entry.Chunks {
				if ref.Codec == "raw" {
					compacted = false
					break
				}
			}
			if compacted {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	entry := f.core.Namespace().Snapshot().Entries[inode]
	var codecs []string
	for _, ref := range entry.Chunks {
		codecs = append(codecs, ref.Codec)
	}
	b.Fatalf("raw-first worker did not drain %d objects: got=%d codecs=%v", want, len(entry.Chunks), codecs)
}
