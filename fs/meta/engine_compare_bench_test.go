package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// BenchmarkMetadataEngines compares production engines through the same Engine
// and Namespace interfaces. Setup and verification are outside the timer. Every
// write sample times its final Sync: ns/op includes both API returns and draining
// all accepted writes to a local fsync boundary. The extra write-return-ns/op and
// final-sync-ns/op metrics split those phases; they are not remote/backend data
// durability or FUSE throughput. Bolt Namespace returns queue acceptance whereas
// synchronous engines return after native commit, so comparing only API returns
// would compare different boundaries. SyncInterval remains enabled at its normal
// 50 ms cadence; the final Sync does not replace the background sync policy.
//
// The directory fixture has 100,000 empty files, is fully synced before timing,
// and reads fixed 256-entry pages at five cursor positions. It measures warm
// Namespace pagination, including Barrier, Range and attribute assembly, without
// a FUSE request or cold-cache claim. Direct transactions overwrite a fixed set
// of four keys with 64-byte values; SyncAlways is a separate per-transaction
// durable case, not a Namespace async-acceptance measurement.
//
// Set COMPACTFS_META_BENCH_ROOT to an existing isolated directory on /data1 to
// select a real disk. Otherwise testing.B.TempDir decides the backing filesystem.
// Each sample creates and removes only its own temporary child after Close.
// Example (fixed iteration counts avoid repeatedly preparing the large fixture):
//
//	CGO_ENABLED=0 GOWORK=off COMPACTFS_META_BENCH_ROOT=/data1/owned-meta-bench \
//	  go test ./fs/meta -run '^$' -bench '^BenchmarkMetadataEngines$' \
//	  -benchmem -benchtime=1000x -count=3 -cpu=1
func BenchmarkMetadataEngines(b *testing.B) {
	engines := []string{EngineBolt, EnginePebble, EngineNative}
	b.Run("direct-update", func(b *testing.B) {
		for _, policy := range []struct {
			name  string
			value SyncPolicy
		}{{"sync-interval", SyncInterval}, {"sync-always", SyncAlways}} {
			b.Run(policy.name, func(b *testing.B) {
				for _, kind := range engines {
					b.Run(kind, func(b *testing.B) { benchmarkEngineFourKeys(b, kind, policy.value) })
				}
			})
		}
	})
	for _, operation := range []struct {
		name string
		run  func(*testing.B, string)
	}{
		{"namespace-attributes", benchmarkEngineAttributes},
		{"namespace-create-remove", benchmarkEngineCreateRemove},
		{"directory-page", benchmarkEngineDirectoryPage},
	} {
		b.Run(operation.name, func(b *testing.B) {
			for _, kind := range engines {
				b.Run(kind, func(b *testing.B) { operation.run(b, kind) })
			}
		})
	}
}

func benchmarkCompareEngine(b *testing.B, kind string, policy SyncPolicy) (Engine, Syncer) {
	b.Helper()
	var directory string
	if root := os.Getenv("COMPACTFS_META_BENCH_ROOT"); root != "" {
		if !filepath.IsAbs(root) {
			b.Fatal("COMPACTFS_META_BENCH_ROOT must be an absolute existing directory")
		}
		info, err := os.Stat(root)
		if err != nil || !info.IsDir() {
			b.Fatalf("COMPACTFS_META_BENCH_ROOT must be an existing directory: %v", err)
		}
		directory, err = os.MkdirTemp(root, "compactfs-meta-engine-bench-")
		if err != nil {
			b.Fatal(err)
		}
	} else {
		directory = b.TempDir()
	}
	path := filepath.Join(directory, "metadata")
	if kind == EngineBolt {
		path += ".db"
	}
	engine, err := Open(Options{Path: path, Engine: kind, SyncPolicy: policy})
	if err != nil {
		_ = os.RemoveAll(directory)
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := engine.Close(); err != nil {
			b.Errorf("close %s at %s: %v", kind, directory, err)
			return
		}
		if err := os.RemoveAll(directory); err != nil {
			b.Errorf("remove own temporary directory %s: %v", directory, err)
		}
	})
	syncer, ok := engine.(Syncer)
	if !ok {
		b.Fatal("comparison engine does not implement Syncer")
	}
	return engine, syncer
}

func benchmarkCompareNamespace(b *testing.B, kind string) (*Namespace, Engine, Syncer) {
	b.Helper()
	engine, syncer := benchmarkCompareEngine(b, kind, SyncInterval)
	namespace, err := OpenNamespace(context.Background(), engine)
	if err != nil {
		b.Fatal(err)
	}
	return namespace, engine, syncer
}

func benchmarkCompareFinalSync(b *testing.B, syncer Syncer, started time.Time) {
	b.Helper()
	returned := time.Since(started)
	syncStarted := time.Now()
	if err := syncer.Sync(context.Background()); err != nil {
		b.Fatal(err)
	}
	drained := time.Since(syncStarted)
	b.StopTimer()
	b.ReportMetric(float64(returned.Nanoseconds())/float64(b.N), "write-return-ns/op")
	b.ReportMetric(float64(drained.Nanoseconds())/float64(b.N), "final-sync-ns/op")
}

func benchmarkEngineFourKeys(b *testing.B, kind string, policy SyncPolicy) {
	ctx := context.Background()
	engine, syncer := benchmarkCompareEngine(b, kind, policy)
	bucket := []byte("benchmark-four-key-transaction")
	keys := [4][]byte{[]byte("inode"), []byte("parent"), []byte("dentry"), []byte("allocator")}
	var value [64]byte
	if err := syncer.Sync(ctx); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	started := time.Now()
	for i := 0; i < b.N; i++ {
		binary.BigEndian.PutUint64(value[:8], uint64(i+1))
		if err := engine.Update(ctx, func(tx Tx) error {
			for _, key := range keys {
				if err := tx.Put(bucket, key, value[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	benchmarkCompareFinalSync(b, syncer, started)
	b.ReportMetric(4, "keys/op")
	if err := engine.View(ctx, func(tx ReadTx) error {
		for _, key := range keys {
			got, err := tx.Get(bucket, key)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, value[:]) {
				return fmt.Errorf("four-key transaction did not retain final value for %q", key)
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func benchmarkEngineAttributes(b *testing.B, kind string) {
	ctx := context.Background()
	namespace, engine, syncer := benchmarkCompareNamespace(b, kind)
	entry, err := namespace.Create(ctx, 1, "file", KindFile, 0o600, 12, 34)
	if err != nil {
		b.Fatal(err)
	}
	if err := syncer.Sync(ctx); err != nil {
		b.Fatal(err)
	}
	var mode uint32
	b.ReportAllocs()
	b.ResetTimer()
	started := time.Now()
	for i := 0; i < b.N; i++ {
		mode = 0o600 | uint32(i&1)*0o040
		if _, err := namespace.UpdateAttributes(ctx, entry.Inode, AttributeUpdate{Mode: &mode}); err != nil {
			b.Fatal(err)
		}
	}
	benchmarkCompareFinalSync(b, syncer, started)
	b.ReportMetric(1, "inodes")
	current, err := namespace.LookupAttr(1, "file")
	if err != nil || current.Inode != entry.Inode || current.Mode != mode {
		b.Fatalf("final Namespace attributes differ: %+v %v", current, err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		value, err := tx.Get([]byte(entriesBucket), inodeKey(entry.Inode))
		if err != nil {
			return err
		}
		durable, err := decodeEntry(value)
		if err != nil {
			return err
		}
		if durable.Mode != mode || durable.Inode != entry.Inode || !durable.ChangeTime.Equal(current.ChangeTime) {
			return fmt.Errorf("native inode record differs from accepted attributes: %+v", durable)
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func benchmarkEngineCreateRemove(b *testing.B, kind string) {
	ctx := context.Background()
	namespace, engine, syncer := benchmarkCompareNamespace(b, kind)
	parent, err := namespace.Create(ctx, 1, "directory", KindDirectory, 0o700, 12, 34)
	if err != nil {
		b.Fatal(err)
	}
	if err := syncer.Sync(ctx); err != nil {
		b.Fatal(err)
	}
	var created Entry
	b.ReportAllocs()
	b.ResetTimer()
	started := time.Now()
	for i := 0; i < b.N; i++ {
		created, err = namespace.Create(ctx, parent.Inode, "file", KindFile, 0o600, 12, 34)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := namespace.Unlink(ctx, parent.Inode, "file"); err != nil {
			b.Fatal(err)
		}
	}
	benchmarkCompareFinalSync(b, syncer, started)
	b.ReportMetric(2, "namespace-mutations/op")
	if _, err := namespace.LookupAttr(parent.Inode, "file"); !errors.Is(err, ErrNotFound) {
		b.Fatalf("removed dentry survived: %v", err)
	}
	if _, err := namespace.Get(created.Inode); !errors.Is(err, ErrNotFound) {
		b.Fatalf("removed inode survived in RAM: %v", err)
	}
	if err := engine.View(ctx, func(tx ReadTx) error {
		for _, record := range []struct{ bucket, key []byte }{
			{[]byte(entriesBucket), inodeKey(created.Inode)},
			{[]byte(dentriesBucket), dentryKey(parent.Inode, "file")},
		} {
			if _, err := tx.Get(record.bucket, record.key); !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("removed native record survived in %q: %v", record.bucket, err)
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func benchmarkEngineDirectoryPage(b *testing.B, kind string) {
	const count, pageSize = 100_000, 256
	ctx := context.Background()
	namespace, _, syncer := benchmarkCompareNamespace(b, kind)
	parent, err := namespace.Create(ctx, 1, "wide", KindDirectory, 0o700, 12, 34)
	if err != nil {
		b.Fatal(err)
	}
	inodes := make([]uint64, count)
	for i := range inodes {
		entry, err := namespace.Create(ctx, parent.Inode, fmt.Sprintf("f-%06d", i), KindFile, 0o600, 12, 34)
		if err != nil {
			b.Fatal(err)
		}
		inodes[i] = entry.Inode
	}
	if err := syncer.Sync(ctx); err != nil {
		b.Fatal(err)
	}
	starts := [...]int{0, 25_000, 50_000, 75_000, count - pageSize}
	var cursors [len(starts)]string
	for i, start := range starts {
		if start > 0 {
			cursors[i] = fmt.Sprintf("f-%06d", start-1)
		}
	}
	verify := func(page []Entry, start int) {
		b.Helper()
		if len(page) != pageSize {
			b.Fatalf("cursor page length=%d, want=%d", len(page), pageSize)
		}
		for offset, entry := range page {
			index := start + offset
			if entry.Inode != inodes[index] || entry.Name != fmt.Sprintf("f-%06d", index) || entry.Parent != parent.Inode || entry.Chunks != nil || entry.Xattrs != nil {
				b.Fatalf("directory page[%d] differs at index %d: %+v", offset, index, entry)
			}
		}
	}
	// Check and warm each selected range before the timer, including a late cursor.
	for i, cursor := range cursors {
		page, err := namespace.ReadDirPage(ctx, parent.Inode, cursor, pageSize)
		if err != nil {
			b.Fatal(err)
		}
		verify(page, starts[i])
	}
	var page []Entry
	var position int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		position = i % len(cursors)
		page, err = namespace.ReadDirPage(ctx, parent.Inode, cursors[position], pageSize)
		if err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(count, "fixture-entries")
	b.ReportMetric(pageSize, "entries/op")
	verify(page, starts[position])
}
