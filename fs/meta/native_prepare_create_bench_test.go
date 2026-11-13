package meta

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

type nativePrepareCreateBenchCase struct {
	root    *nativeNode
	initial map[string][]byte
	changed map[string][]byte
	updates []*nativeUpdate
	wantOps []nativeMutation
}

func nativePrepareCreateBenchKey(b *testing.B, bucket, key []byte) string {
	b.Helper()
	encoded, err := nativeKey(bucket, key)
	if err != nil {
		b.Fatal(err)
	}
	return encoded
}

func nativePrepareCreateBenchValue(b *testing.B, entry Entry) []byte {
	b.Helper()
	value, err := encodeEntryMetadata(entry)
	if err != nil {
		b.Fatal(err)
	}
	return value
}

func nativePrepareCreateBenchSetup(b *testing.B, fixture nativePrepareBenchFixture, shape string, count int) nativePrepareCreateBenchCase {
	b.Helper()
	ctx := context.Background()
	c := nativePrepareCreateBenchCase{initial: make(map[string][]byte), changed: make(map[string][]byte)}
	entries, dentries, state := []byte(entriesBucket), []byte(dentriesBucket), []byte(stateBucket)
	nextKey := []byte(stateNextIno)
	next := uint64(100_002)
	if shape == "create-three-puts" {
		// Already-persisted high water from a later reserved inode: callbacks
		// arrive in descending inode order and must never lower the allocator.
		next += uint64(count + 7)
	}
	allocator := make([]byte, 8)
	binary.BigEndian.PutUint64(allocator, next)
	encodedNext := nativePrepareCreateBenchKey(b, state, nextKey)
	c.initial[encodedNext] = allocator
	var owner nativeTreeOwner
	c.root = owner.put(fixture.root, encodedNext, allocator)
	addExpected := func(bucket, key, value []byte) {
		encoded := nativePrepareCreateBenchKey(b, bucket, key)
		c.changed[encoded] = value
		c.wantOps = append(c.wantOps, nativeMutation{key: encoded, value: value})
	}

	if shape == "create-three-puts" || shape == "create-four-puts" {
		// Capture the actual production callback, including putNextInode's
		// owned Get and conditional allocator Put. Capture/encoding is untimed;
		// allocator Get/encoding/Put inside that callback remains timed.
		capture := &createDelayedEngine{}
		store := &EngineStore{Engine: capture}
		for index := 0; index < count; index++ {
			inode := uint64(100_002 + index)
			if shape == "create-three-puts" {
				inode = uint64(100_002 + count - 1 - index)
			}
			stamp := time.Unix(1_700_000_000, int64(index+1))
			entry := Entry{Inode: inode, Parent: 1, Name: fmt.Sprintf("created-%06d", index), Kind: KindFile, Mode: 0644, UID: 12, GID: 34, AccessTime: stamp, ModTime: stamp, ChangeTime: stamp}
			parent := Entry{Inode: 1, Kind: KindDirectory, Mode: 0755, ModTime: stamp, ChangeTime: stamp}
			if err := store.applyCreate(ctx, entry, parent); err != nil {
				b.Fatal(err)
			}
			inodeBytes := inodeKey(entry.Inode)
			addExpected(dentries, dentryKey(entry.Parent, entry.Name), inodeBytes)
			addExpected(entries, inodeBytes, nativePrepareCreateBenchValue(b, entry))
			addExpected(entries, inodeKey(parent.Inode), nativePrepareCreateBenchValue(b, parent))
			if shape == "create-four-puts" {
				advanced := make([]byte, 8)
				binary.BigEndian.PutUint64(advanced, inode+1)
				addExpected(state, nextKey, advanced)
			}
		}
		if len(capture.accepted) != count {
			b.Fatal("production create did not produce one async callback per entry")
		}
		for _, fn := range capture.accepted {
			c.updates = append(c.updates, &nativeUpdate{ctx: ctx, async: true, fn: fn})
		}
		return c
	}

	permutation := rand.New(rand.NewSource(20261113)).Perm(100_000)
	for index := 0; index < count; index++ {
		if shape == "empty-callback" {
			c.updates = append(c.updates, &nativeUpdate{ctx: ctx, async: true, fn: func(Tx) error { return nil }})
			continue
		}
		entryIndex := 50_000 + index
		if shape == "random-single-put" {
			entryIndex = permutation[index]
		}
		entry := nativePrepareBenchEntry(entryIndex)
		key := inodeKey(entry.Inode)
		encoded := nativePrepareCreateBenchKey(b, entries, key)
		original := fixture.values[encoded]
		entry.Mode = 0600
		entry.ChangeTime = time.Unix(1_700_000_000, int64(index+1))
		value := nativePrepareCreateBenchValue(b, entry)
		addExpected(entries, key, value)
		fn := func(tx Tx) error { return tx.Put(entries, key, value) }
		if shape == "range-freeze-then-put" {
			fn = func(tx Tx) error {
				seen := 0
				err := tx.(RangeReadTx).Range(entries, key, nil, func(k, v []byte) (bool, error) {
					seen++
					if !bytes.Equal(k, key) || !bytes.Equal(v, original) {
						return false, fmt.Errorf("range did not capture the original inode")
					}
					if err := tx.Put(entries, key, value); err != nil {
						return false, err
					}
					if !bytes.Equal(v, original) {
						return false, fmt.Errorf("put changed a borrowed range value")
					}
					return false, nil
				})
				if err == nil && seen != 1 {
					return fmt.Errorf("range visited %d records instead of one", seen)
				}
				return err
			}
		}
		c.updates = append(c.updates, &nativeUpdate{ctx: ctx, async: shape != "sync-single-put", fn: fn})
	}
	return c
}

func nativePrepareCreateBenchVerify(b *testing.B, fixture nativePrepareBenchFixture, c nativePrepareCreateBenchCase, frames []nativePreparedBatch, final *nativeNode) {
	b.Helper()
	var actual []nativeMutation
	for _, frame := range frames {
		actual = append(actual, frame.ops...)
	}
	if len(actual) != len(c.wantOps) || (len(actual) == 0 && len(frames) != 0) || (len(actual) > 0 && len(frames) != 1) {
		b.Fatalf("prepared frames=%d operations=%d, want operations=%d", len(frames), len(actual), len(c.wantOps))
	}
	for index, want := range c.wantOps {
		got := actual[index]
		if got.key != want.key || got.remove || !bytes.Equal(got.value, want.value) {
			b.Fatalf("frame operation %d changed key/value/order", index)
		}
	}
	for key, original := range fixture.values {
		if got, ok := nativeGet(fixture.root, key); !ok || !bytes.Equal(got, original) {
			b.Fatal("shared seed root was changed")
		}
		if got, ok := nativeGet(c.root, key); !ok || !bytes.Equal(got, original) {
			b.Fatal("prepare changed its published input root")
		}
		want := original
		if value, ok := c.changed[key]; ok {
			want = value
		}
		if got, ok := nativeGet(final, key); !ok || !bytes.Equal(got, want) {
			b.Fatal("final root lost or changed an original key")
		}
	}
	for key, original := range c.initial {
		if got, ok := nativeGet(c.root, key); !ok || !bytes.Equal(got, original) {
			b.Fatal("prepare changed its original allocator")
		}
	}
	wantRecords := len(fixture.values) + len(c.initial)
	for key, want := range c.changed {
		if got, ok := nativeGet(final, key); !ok || !bytes.Equal(got, want) {
			b.Fatal("final root lost an expected new/changed key")
		}
		if _, seeded := fixture.values[key]; !seeded {
			if _, initial := c.initial[key]; !initial {
				wantRecords++
			}
		}
	}
	it := nativeSeek(final, "")
	records := 0
	for node := it.next(); node != nil; node = it.next() {
		records++
		want, ok := c.changed[node.key]
		if !ok {
			want, ok = c.initial[node.key]
		}
		if !ok {
			want, ok = fixture.values[node.key]
		}
		if !ok || !bytes.Equal(node.value, want) {
			b.Fatal("final root contains an unexpected key/value")
		}
	}
	if records != wantRecords {
		b.Fatalf("final root records=%d want=%d", records, wantRecords)
	}
}

// BenchmarkNativePrepareCreateCallbacks measures only prepareUpdates RAM work.
// All 12 cells share the existing 100k empty-file inode+dentry seed. Create3/4
// capture real applyCreate async callbacks: three puts with a preexisting higher
// allocator versus four puts advancing it, at 1/2/4/16 callbacks. Four controls
// cover one synchronous Put, 16 fixed-random single Puts, 16 empty callbacks,
// and four one-record Range callbacks that freeze then Put. Range is not a full
// namespace scan. Fixture, capture, contexts, paths/keys/values/expected records,
// and full old/new root plus immutable frame validation are outside the timer.
// The production allocator's Get and conditional value creation stay inside its
// captured callback. Each iteration restarts at the same input root and retains
// only the last result. ns/op and B/allocs describe one callback group; separate
// callbacks/op and ns/callback metrics state the denominator. No queue admission,
// timer batching, WAL encoding/I/O, fsync, Namespace publication or FUSE is timed.
// This source uses only existing helpers and compiles unchanged on both trees.
func BenchmarkNativePrepareCreateCallbacks(b *testing.B) {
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
			engine := &NativeEngine{frameBudget: nativeMaxPayload}
			var frames []nativePreparedBatch
			var final *nativeNode
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				var failed *nativeUpdate
				var err error
				frames, final, failed, err = engine.prepareUpdates(c.root, c.updates)
				if err != nil || failed != nil {
					b.Fatal("prepare failed", failed, err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(cell.count), "callbacks/op")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*cell.count), "ns/callback")
			nativePrepareCreateBenchVerify(b, fixture, c, frames, final)
		})
	}
}
