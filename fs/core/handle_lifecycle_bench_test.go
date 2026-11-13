package core

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkHandleLifecycle measures actual SDK OpenData/OpenFile and Release
// with a MemoryEngine, raw codec, 4 KiB chunks, one worker and no read cache,
// staging, history or disk. Each iteration obtains a new shared Handle after
// the previous iteration released all references. It does not create a new
// namespace inode each iteration or measure FUSE, durable storage or throughput.
//
// The write control is the first WriteAt on each newly opened Handle, not the
// first write to a new empty file. Its single inode was seeded with the same
// byte before timing. Each iteration performs a real read/modify/write job and
// Fsync before Release; the immutable backend deduplicates that existing byte.
// Empty-file first write, full data/attributes, shared references and cleanup
// are separately checked outside timing. No per-iteration timer pauses, forced
// GC, runtime settings, fixture resets or direct metadata edits are used.
//
// Keep BenchmarkOpenFileManifest unchanged as the 0/1024/65536-reference
// controls. Fixture construction, verification and filesystem shutdown are
// outside the measured loop; regular worker/diagnostic bookkeeping is inside.
func BenchmarkHandleLifecycle(b *testing.B) {
	for _, name := range []string{
		"fresh-open-release",
		"alias-overlap",
		"read-one-byte",
		"write-one-byte-fsync",
	} {
		b.Run(name, func(b *testing.B) {
			withData := name == "read-one-byte" || name == "write-one-byte-fsync"
			x := newHandleLifecycleBench(b, withData, name == "alias-overlap")
			x.verifyReferences(b)
			beforeEntry := x.entry(b)
			before := x.fs.StatsSnapshot()
			var one [1]byte
			value := []byte{0x5a}
			b.ReportAllocs()
			switch name {
			case "fresh-open-release":
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					file, err := x.fs.OpenData(x.ctx, x.inode)
					if err != nil {
						b.Fatal(err)
					}
					if code := file.Release(x.ctx); code != 0 {
						b.Fatal(code)
					}
				}
			case "alias-overlap":
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					first, err := x.fs.OpenFile(x.ctx, 1, "file")
					if err != nil {
						b.Fatal(err)
					}
					second, err := x.fs.OpenFile(x.ctx, 1, "alias")
					if err != nil {
						b.Fatal(err)
					}
					if code := first.Release(x.ctx); code != 0 {
						b.Fatal(code)
					}
					if code := second.Release(x.ctx); code != 0 {
						b.Fatal(code)
					}
				}
			case "read-one-byte":
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					file, err := x.fs.OpenData(x.ctx, x.inode)
					if err != nil {
						b.Fatal(err)
					}
					n, err := file.ReadAt(x.ctx, one[:], 0)
					if err != nil || n != 1 || one[0] != value[0] {
						b.Fatalf("read: n=%d byte=%x error=%v", n, one[0], err)
					}
					if code := file.Release(x.ctx); code != 0 {
						b.Fatal(code)
					}
				}
			case "write-one-byte-fsync":
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					file, err := x.fs.OpenData(x.ctx, x.inode)
					if err != nil {
						b.Fatal(err)
					}
					n, err := file.WriteAt(x.ctx, value, 0)
					if err != nil || n != 1 {
						b.Fatalf("write: n=%d error=%v", n, err)
					}
					if code := file.Fsync(x.ctx); code != 0 {
						b.Fatal(code)
					}
					if code := file.Release(x.ctx); code != 0 {
						b.Fatal(code)
					}
				}
			default:
				b.Fatalf("unknown lifecycle case %q", name)
			}
			b.StopTimer()
			after := x.fs.StatsSnapshot()
			x.verifyClosed(b, nil)
			x.verifyMetrics(b, name, before, after, int64(b.N))
			afterEntry := x.entry(b)
			if name == "write-one-byte-fsync" {
				// These two timestamps legitimately advance. Require both
				// authoritative and public attributes to expose their exact
				// final values rather than assigning a synthetic expectation.
				if afterEntry.ModTime.Before(beforeEntry.ModTime) || afterEntry.ChangeTime.Before(beforeEntry.ChangeTime) {
					b.Fatal("first write moved inode times backwards")
				}
				want := beforeEntry
				want.ModTime, want.ChangeTime = afterEntry.ModTime, afterEntry.ChangeTime
				if !handleLifecycleBenchEntryEqual(afterEntry, want) {
					b.Fatal("first write changed fixed attributes or immutable data reference")
				}
				public, err := x.fs.Attr(x.inode)
				if err != nil {
					b.Fatal(err)
				}
				want.Chunks, want.Xattrs = nil, nil
				if !handleLifecycleBenchEntryEqual(public, want) {
					b.Fatal("published attributes disagree with final namespace attributes")
				}
			} else if !handleLifecycleBenchEntryEqual(afterEntry, beforeEntry) {
				b.Fatal("open/read/release changed inode attributes or manifest")
			}
			if withData {
				x.verifyByte(b)
			}
			x.verifyReferences(b)
			x.verifyClosed(b, nil)
		})
	}
}

type handleLifecycleBench struct {
	ctx   context.Context
	fs    *FileSystem
	inode uint64
	alias bool
}

func newHandleLifecycleBench(b *testing.B, withData, alias bool) *handleLifecycleBench {
	b.Helper()
	ctx := context.Background()
	engine := meta.NewMemoryEngine()
	ns, err := meta.OpenNamespace(ctx, engine)
	if err != nil {
		_ = engine.Close()
		b.Fatal(err)
	}
	fs, err := New(Config{
		Namespace: ns,
		Chunks:    &chunk.Store{Backend: backend.NewMemory(), Codec: codec.Raw{}, MaxAttempts: 1},
		ChunkSize: 4096, Workers: 1, WriteQueue: 1, Read: &ReadConfig{},
	})
	if err != nil {
		_ = engine.Close()
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := fs.Close(); err != nil {
			b.Error(err)
		}
		if err := engine.Close(); err != nil {
			b.Error(err)
		}
	})
	entry, err := ns.Create(ctx, 1, "file", meta.KindFile, 0o640, 123, 456)
	if err != nil {
		b.Fatal(err)
	}
	x := &handleLifecycleBench{ctx: ctx, fs: fs, inode: entry.Inode, alias: alias}
	if alias {
		if _, err := fs.Link(ctx, entry.Inode, 1, "alias"); err != nil {
			b.Fatal(err)
		}
	}
	if withData {
		// This actual empty-file first write also checks the lazy-init path
		// before the timed steady control, without bypassing production APIs.
		file, err := fs.OpenData(ctx, entry.Inode)
		if err != nil {
			b.Fatal(err)
		}
		n, err := file.WriteAt(ctx, []byte{0x5a}, 0)
		if err != nil || n != 1 {
			b.Fatalf("seed first write: n=%d error=%v", n, err)
		}
		if code := file.Fsync(ctx); code != 0 {
			b.Fatal(code)
		}
		if code := file.Release(ctx); code != 0 {
			b.Fatal(code)
		}
		x.verifyByte(b)
	}
	got := x.entry(b)
	wantLinks, wantSize, wantRefs := uint32(1), int64(0), 0
	if alias {
		wantLinks = 2
	}
	if withData {
		wantSize, wantRefs = 1, 1
	}
	if got.Kind != meta.KindFile || got.Inode != entry.Inode || got.Parent != 1 || got.Name != "file" || got.Mode != 0o640 || got.UID != 123 || got.GID != 456 || got.Nlink != wantLinks || got.Size != wantSize || len(got.Chunks) != wantRefs || got.ModTime.IsZero() || got.AccessTime.IsZero() || got.ChangeTime.IsZero() {
		b.Fatalf("invalid lifecycle fixture: %+v", got)
	}
	if withData {
		ref := got.Chunks[0]
		if ref.Hash != chunk.Hash([]byte{0x5a}) || ref.RawSize != 1 || ref.StoredSize != 1 || ref.Codec != "raw" || ref.Manifest != "" {
			b.Fatalf("invalid seeded data reference: %+v", ref)
		}
	}
	x.verifyClosed(b, nil)
	return x
}

func (x *handleLifecycleBench) entry(b *testing.B) meta.Entry {
	b.Helper()
	entry, err := x.fs.namespace.Get(x.inode)
	if err != nil {
		b.Fatal(err)
	}
	return entry
}

func handleLifecycleBenchEntryEqual(a, b meta.Entry) bool {
	if !a.ModTime.Equal(b.ModTime) || !a.AccessTime.Equal(b.AccessTime) || !a.ChangeTime.Equal(b.ChangeTime) {
		return false
	}
	a.ModTime, b.ModTime = time.Time{}, time.Time{}
	a.AccessTime, b.AccessTime = time.Time{}, time.Time{}
	a.ChangeTime, b.ChangeTime = time.Time{}, time.Time{}
	return reflect.DeepEqual(a, b)
}

func (x *handleLifecycleBench) verifyByte(b *testing.B) {
	b.Helper()
	file, err := x.fs.OpenData(x.ctx, x.inode)
	if err != nil {
		b.Fatal(err)
	}
	var one [1]byte
	n, err := file.ReadAt(x.ctx, one[:], 0)
	if err != nil || n != 1 || one[0] != 0x5a {
		b.Fatalf("verified read: n=%d byte=%x error=%v", n, one[0], err)
	}
	if code := file.Release(x.ctx); code != 0 {
		b.Fatal(code)
	}
}

func (x *handleLifecycleBench) verifyReferences(b *testing.B) {
	b.Helper()
	first, err := x.fs.OpenFile(x.ctx, 1, "file")
	if err != nil {
		b.Fatal(err)
	}
	x.fs.openMu.Lock()
	initial := first.h.refs == 1 && x.fs.openHandles[x.inode] == first.h && len(x.fs.openHandles) == 1
	x.fs.openMu.Unlock()
	if !initial {
		b.Fatal("initial open does not own exactly one reference")
	}
	if x.alias {
		second, err := x.fs.OpenFile(x.ctx, 1, "alias")
		if err != nil {
			b.Fatal(err)
		}
		x.fs.openMu.Lock()
		shared := second.h == first.h && first.h.refs == 2 && x.fs.openHandles[x.inode] == first.h && len(x.fs.openHandles) == 1
		x.fs.openMu.Unlock()
		if !shared {
			b.Fatal("overlapping hard links did not share exactly two references")
		}
		if code := first.Release(x.ctx); code != 0 {
			b.Fatal(code)
		}
		x.fs.openMu.Lock()
		retained := second.h.refs == 1 && x.fs.openHandles[x.inode] == second.h && len(x.fs.openHandles) == 1
		x.fs.openMu.Unlock()
		if !retained {
			b.Fatal("first alias release retired the remaining owner")
		}
		got, err := second.Stat(x.ctx)
		want := x.entry(b)
		want.Chunks, want.Xattrs = nil, nil
		if err != nil || !handleLifecycleBenchEntryEqual(got, want) {
			b.Fatal("remaining alias lost current attributes")
		}
		if code := second.Release(x.ctx); code != 0 {
			b.Fatal(code)
		}
	} else if code := first.Release(x.ctx); code != 0 {
		b.Fatal(code)
	}
	x.verifyClosed(b, first.h)
}

func (x *handleLifecycleBench) verifyClosed(b *testing.B, h *Handle) {
	b.Helper()
	x.fs.openMu.Lock()
	closed := len(x.fs.openHandles) == 0
	if h != nil {
		closed = closed && h.refs == 0
	}
	x.fs.openMu.Unlock()
	if !closed {
		b.Fatal("released handles retain open owners")
	}
	if h != nil {
		h.mu.Lock()
		idle := len(h.pending) == 0 && len(h.active) == 0 && len(h.jobs) == 0 && h.firstErr == nil
		h.mu.Unlock()
		if !idle {
			b.Fatal("released handle retains jobs, dirty chunks or a sticky error")
		}
	}
	x.fs.stagedMu.RLock()
	staged := len(x.fs.stagedFiles)
	x.fs.stagedMu.RUnlock()
	stats := x.fs.StatsSnapshot()
	if staged != 0 || stats.QueuePendingJobs != 0 || stats.QueuePendingBytes != 0 || stats.QueueSubmittedJobs != stats.QueueCompletedJobs || stats.QueueErrors != 0 || stats.ChunkPutErrors != 0 || stats.BackendPutErrors != 0 || stats.BackendGetErrors != 0 {
		b.Fatal("lifecycle fixture retains asynchronous work, staging or I/O errors")
	}
}

func (x *handleLifecycleBench) verifyMetrics(b *testing.B, name string, before, after Stats, n int64) {
	b.Helper()
	reads, writes, fsyncs, releases, puts, stats := int64(0), int64(0), int64(0), n, int64(0), int64(0)
	switch name {
	case "alias-overlap":
		releases = 2 * n
	case "read-one-byte":
		reads = n
	case "write-one-byte-fsync":
		writes, fsyncs, puts, stats = n, n, n, n
	}
	if after.ReadOperations-before.ReadOperations != reads || after.WriteOperations-before.WriteOperations != writes || after.FsyncOperations-before.FsyncOperations != fsyncs || after.ReleaseOperations-before.ReleaseOperations != releases || after.FlushOperations != before.FlushOperations {
		b.Fatal("unexpected public handle operation counts")
	}
	if after.BackendGetOperations-before.BackendGetOperations != reads+writes || after.BackendStatOperations-before.BackendStatOperations != stats || after.BackendPutOperations != before.BackendPutOperations || after.PutOperations-before.PutOperations != puts || after.ChunkPutOperations-before.ChunkPutOperations != puts || after.QueueSubmittedJobs-before.QueueSubmittedJobs != puts || after.QueueCompletedJobs-before.QueueCompletedJobs != puts {
		b.Fatal("unexpected RAM payload, deduplication or worker operation counts")
	}
	if after.QueuePendingJobs != 0 || after.QueuePendingBytes != 0 || after.QueueErrors != before.QueueErrors || after.BackendPutErrors != before.BackendPutErrors || after.BackendGetErrors != before.BackendGetErrors {
		b.Fatal("timed lifecycle left work pending or failed payload I/O")
	}
}
