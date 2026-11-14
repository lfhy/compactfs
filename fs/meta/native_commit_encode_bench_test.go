package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"testing"
)

// Write only retains the final encoded frame. These cells fit one frame, and
// commitUpdates never calls Sync or Close under the explicit SyncNever policy.
// No goroutine, queue, filesystem, or fake acknowledgement worker is involved.
type nativeCommitEncodeBenchFile struct {
	frame  []byte
	bytes  int
	writes int
}

func (f *nativeCommitEncodeBenchFile) Write(p []byte) (int, error) {
	f.frame = p
	f.bytes += len(p)
	f.writes++
	return len(p), nil
}
func (*nativeCommitEncodeBenchFile) Sync() error  { panic("benchmark unexpectedly called Sync") }
func (*nativeCommitEncodeBenchFile) Close() error { panic("benchmark unexpectedly called Close") }

func nativeCommitEncodeBenchSameOps(a, b []nativeMutation) bool {
	if len(a) != len(b) {
		return false
	}
	for i, op := range a {
		if op.key != b[i].key || op.remove != b[i].remove || !bytes.Equal(op.value, b[i].value) {
			return false
		}
	}
	return true
}

// Accept either the unchanged original stream or its last-occurrence stream.
// This is shared by both versions, so validation does not select a variant or
// assume a candidate's physical operation count. Original callbacks and their
// exact descriptor order are checked independently by the existing verifier.
func nativeCommitEncodeBenchVerifyFrame(b *testing.B, file *nativeCommitEncodeBenchFile, original []nativeMutation) int {
	b.Helper()
	if len(original) == 0 {
		if file.writes != 0 || file.bytes != 0 || len(file.frame) != 0 {
			b.Fatal("empty callbacks manufactured a WAL frame")
		}
		return 0
	}
	frame := file.frame
	if file.writes != 1 || len(frame) < nativeFrameSize+4 || file.bytes != len(frame) {
		b.Fatal("expected exactly one complete captured WAL frame")
	}
	if string(frame[:4]) != "NTX1" || binary.BigEndian.Uint32(frame[4:8]) != nativeVersion || binary.BigEndian.Uint64(frame[16:24]) != 1 {
		b.Fatal("encoded frame magic/version/sequence changed")
	}
	if binary.BigEndian.Uint64(frame[8:16]) != uint64(len(frame)-nativeFrameSize) || binary.BigEndian.Uint32(frame[24:28]) != crc32.Checksum(frame[:24], nativeCRC) || binary.BigEndian.Uint32(frame[28:32]) != crc32.Checksum(frame[nativeFrameSize:], nativeCRC) {
		b.Fatal("encoded frame length/header CRC/payload CRC mismatch")
	}
	actual, err := nativeDecodePayload(frame[nativeFrameSize:])
	if err != nil {
		b.Fatal("actual commit frame did not decode", err)
	}
	last := make(map[string]int)
	for i, op := range original {
		last[op.key] = i
	}
	var finalOps []nativeMutation
	for i, op := range original {
		if last[op.key] == i {
			finalOps = append(finalOps, op)
		}
	}
	if !nativeCommitEncodeBenchSameOps(actual, original) && !nativeCommitEncodeBenchSameOps(actual, finalOps) {
		b.Fatal("physical frame changed final values or last-occurrence operation order")
	}
	wantLast := make(map[string]nativeMutation)
	gotLast := make(map[string]nativeMutation)
	for _, op := range original {
		wantLast[op.key] = op
	}
	encodedBytes := nativeFrameSize + 4
	for _, op := range actual {
		gotLast[op.key] = op
		encodedBytes += 13 + len(op.key) + len(op.value)
	}
	if len(wantLast) != len(gotLast) || encodedBytes != file.bytes {
		b.Fatal("frame final-key set or exact physical byte count changed")
	}
	for key, want := range wantLast {
		got, ok := gotLast[key]
		if !ok || got.remove != want.remove || !bytes.Equal(got.value, want.value) {
			b.Fatal("encoded final state differs from the logical callback stream")
		}
	}
	return len(actual)
}

// BenchmarkNativeCommitEncodeCallbacks uses the actual production commitUpdates
// path on both unchanged base and candidate code. The existing fixture captures
// real Create callbacks, including allocator Get and conditional Put. The eight
// Create3/Create4 cells have 1/2/4/16 callbacks; four existing controls cover one
// synchronous Put, 16 unique random Puts, four Range/freeze/nested-Put callbacks,
// and 16 empty callbacks. One iteration is one complete callback group.
//
// Timing includes common root/pending/sequence/sink resets, callback preparation,
// real bounded frame encoding and CRC, discard Write, locks, and root publication.
// No admission queue, batch timer, disk, fsync, Namespace publication, or FUSE is
// measured. A public View lease spans the entire timed loop: this is a held-View
// COW control, not a zero-reader publication measurement. The sink retains only
// the final result, not N live encoded frames.
// Setup plus full old/new root, original callback-op, actual-frame CRC/decode,
// final-state/order, byte-count, pending, and sequence verification is untimed.
// wal-B/op and physical-ops/op describe the actual last commit, not logical ops
// or throughput; no metadata MB/s is inferred. The shared source references no
// candidate-only encoder API and must be byte-identical in both worktrees.
func BenchmarkNativeCommitEncodeCallbacks(b *testing.B) {
	fixture := nativePrepareBenchSeed(b)
	type cell struct {
		shape string
		count int
	}
	var cells []cell
	for _, count := range []int{1, 2, 4, 16} {
		cells = append(cells, cell{"create-three-puts", count}, cell{"create-four-puts", count})
	}
	cells = append(cells, cell{"sync-single-put", 1}, cell{"random-single-put", 16}, cell{"empty-callback", 16}, cell{"range-freeze-then-put", 4})
	for _, cell := range cells {
		b.Run(fmt.Sprintf("%s/callbacks-%d", cell.shape, cell.count), func(b *testing.B) {
			c := nativePrepareCreateBenchSetup(b, fixture, cell.shape, cell.count)
			file := &nativeCommitEncodeBenchFile{}
			engine := &NativeEngine{file: file, root: c.root, frameBudget: nativeMaxPayload, policy: SyncNever}
			// This independent untimed preparation preserves the original logical
			// stream for the old/new root and physical-WAL verification below.
			prepared, _, failed, err := engine.prepareUpdates(c.root, c.updates)
			if err != nil || failed != nil || len(prepared) > 1 {
				b.Fatal("invalid one-frame benchmark fixture", failed, err)
			}
			// The fixture root is reused across iterations. Keep it publicly pinned
			// even when an implementation can otherwise publish overwrites in place.
			if err := engine.View(context.Background(), func(ReadTx) error {
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					engine.root = c.root
					engine.pending.Store(int64(cell.count))
					engine.seq = 0
					file.frame, file.bytes, file.writes = nil, 0, 0
					engine.commitUpdates(c.updates)
				}
				b.StopTimer()
				return nil
			}); err != nil {
				b.Fatal("held View", err)
			}
			if engine.failure != nil || engine.pending.Load() != 0 || engine.seq != uint64(file.writes) || file.writes != len(prepared) {
				b.Fatal("commit failed or changed pending/frame/sequence accounting", engine.failure, engine.pending.Load(), engine.seq, file.writes)
			}
			nativePrepareCreateBenchVerify(b, fixture, c, prepared, engine.root)
			physicalOps := nativeCommitEncodeBenchVerifyFrame(b, file, c.wantOps)
			b.ReportMetric(float64(cell.count), "callbacks/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*cell.count), "ns/callback")
			b.ReportMetric(float64(len(c.wantOps)), "logical-ops/op")
			b.ReportMetric(float64(physicalOps), "physical-ops/op")
			b.ReportMetric(float64(file.bytes), "wal-B/op")
		})
	}
}
