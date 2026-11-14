package meta

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"
)

// Reuse the 100k inode+dentry fixture, but rebuild its published root through
// ordinary production Put. This makes seed values undergo its real defensive
// clone/size-class rounding instead of retaining encodeEntry's spare capacity.
// All of this work, including release of the temporary operation descriptors,
// is outside the prepare timer and is identical on the two versions.
func nativePrepareAttributesSeed(b *testing.B) nativePrepareBenchFixture {
	b.Helper()
	fixture := nativePrepareBenchSeed(b)
	tx := nativeWriteTx{nativeReadTx: nativeReadTx{ctx: context.Background()}, bytes: 4}
	it := nativeSeek(fixture.root, "")
	for node := it.next(); node != nil; node = it.next() {
		bucket, key, err := nativeSplitKey(node.key)
		if err != nil {
			b.Fatal(err)
		}
		if err := tx.Put(bucket, key, node.value); err != nil {
			b.Fatal(err)
		}
	}
	fixture.root = tx.root
	it = nativeSeek(fixture.root, "")
	for node := it.next(); node != nil; node = it.next() {
		fixture.values[node.key] = bytes.Clone(node.value)
	}
	return fixture
}

func nativePrepareAttributesCapture(b *testing.B, count int) (*Namespace, *createDelayedEngine) {
	b.Helper()
	ctx := context.Background()
	// Namespace capture needs only the target entries and their real parent;
	// the actual native prepare root still contains all 100k empty files. Use
	// normal Save/Open validation rather than constructing a synthetic callback.
	snapshot := NewSnapshot()
	snapshot.NextInode = 100002
	for index := 0; index < count; index++ {
		entry := nativePrepareBenchEntry(50000 + index)
		snapshot.Entries[entry.Inode] = entry
	}
	memory := NewMemoryEngine()
	b.Cleanup(func() { memory.Close() })
	if err := (&EngineStore{Engine: memory}).Save(ctx, snapshot); err != nil {
		b.Fatal(err)
	}
	ns, err := OpenNamespace(ctx, memory)
	if err != nil {
		b.Fatal(err)
	}
	capture := &createDelayedEngine{Engine: memory, accepted: make([]func(Tx) error, 0, count)}
	ns.store.Engine = capture
	return ns, capture
}

func nativePrepareAttributesCase(b *testing.B, fixture nativePrepareBenchFixture, count int, ordinary bool) nativePrepareCreateBenchCase {
	b.Helper()
	ctx := context.Background()
	ns, capture := nativePrepareAttributesCapture(b, count)
	c := nativePrepareCreateBenchCase{root: fixture.root, changed: make(map[string][]byte, count)}
	for index := 0; index < count; index++ {
		entry := nativePrepareBenchEntry(50000 + index)
		mode := uint32(0600)
		stamp := time.Unix(1700000000, int64(index+1)).UTC()
		accepted, err := ns.UpdateAttributes(ctx, entry.Inode, AttributeUpdate{Mode: &mode, ModTime: &stamp})
		if err != nil {
			b.Fatal(err)
		}
		// The expected bytes come from the accepted public attributes, not a
		// reimplementation of the production callback or its optional dispatch.
		value := nativePrepareCreateBenchValue(b, accepted)
		encoded := nativePrepareCreateBenchKey(b, []byte(entriesBucket), inodeKey(entry.Inode))
		c.changed[encoded] = value
		c.wantOps = append(c.wantOps, nativeMutation{key: encoded, value: value})
	}
	if len(capture.accepted) != count {
		b.Fatal("expected one actual attribute callback per request")
	}
	for index, fn := range capture.accepted {
		if ordinary {
			entry := nativePrepareBenchEntry(50000 + index)
			key := inodeKey(entry.Inode)
			value := c.wantOps[index].value
			fn = func(tx Tx) error { return tx.Put([]byte(entriesBucket), key, value) }
		}
		c.updates = append(c.updates, &nativeUpdate{ctx: ctx, async: true, fn: fn})
	}
	return c
}

// Capacity is a retained-slice clue, not RSS, allocator accounting or a unique
// backing-allocation census. Count each final tree value once; frame/root
// sharing is checked separately and is not added to the retained-tree sum.
func nativePrepareAttributesRetained(b *testing.B, fixture nativePrepareBenchFixture, c nativePrepareCreateBenchCase, frames []nativePreparedBatch, final *nativeNode) {
	b.Helper()
	var oldLength, oldCapacity, length, capacity int
	for _, root := range []struct {
		node *nativeNode
		old  bool
	}{{fixture.root, true}, {final, false}} {
		it := nativeSeek(root.node, "")
		for n := it.next(); n != nil; n = it.next() {
			if root.old {
				oldLength += len(n.value)
				oldCapacity += cap(n.value)
			} else {
				length += len(n.value)
				capacity += cap(n.value)
			}
		}
	}
	var changedLength, changedCapacity, shared int
	for _, frame := range frames {
		for _, op := range frame.ops {
			value, ok := nativeGet(final, op.key)
			if !ok || len(value) == 0 || len(op.value) == 0 || &value[0] != &op.value[0] {
				b.Fatal("frame and root unexpectedly disagree on owned value storage")
			}
			shared++
		}
	}
	for key := range c.changed {
		value, ok := nativeGet(final, key)
		if !ok {
			b.Fatal("missing changed inode")
		}
		changedLength += len(value)
		changedCapacity += cap(value)
	}
	// Build the same final values through actual public Put as an untimed
	// compact-clone reference. This isolates retained capacity from legitimate
	// value-length growth (ctime/mtime) relative to the original seed.
	reference := nativeWriteTx{nativeReadTx: nativeReadTx{root: fixture.root, ctx: context.Background()}, bytes: 4}
	for key, value := range c.changed {
		bucket, logical, err := nativeSplitKey(key)
		if err != nil {
			b.Fatal(err)
		}
		if err := reference.Put(bucket, logical, value); err != nil {
			b.Fatal(err)
		}
	}
	var referenceCapacity, referenceChangedCapacity int
	it := nativeSeek(reference.root, "")
	for node := it.next(); node != nil; node = it.next() {
		referenceCapacity += cap(node.value)
	}
	for key := range c.changed {
		value, ok := nativeGet(reference.root, key)
		if !ok {
			b.Fatal("public Put reference omitted changed inode")
		}
		referenceChangedCapacity += cap(value)
	}
	b.ReportMetric(float64(referenceCapacity), "public-put-root-cap-B")
	b.ReportMetric(float64(referenceChangedCapacity), "public-put-changed-cap-B")
	b.ReportMetric(float64(capacity-referenceCapacity), "extra-root-cap-B")
	b.ReportMetric(float64(oldLength), "seed-value-len-B")
	b.ReportMetric(float64(oldCapacity), "seed-value-cap-B")
	b.ReportMetric(float64(length), "root-value-len-B")
	b.ReportMetric(float64(capacity), "root-value-cap-B")
	b.ReportMetric(float64(changedLength), "changed-value-len-B")
	b.ReportMetric(float64(changedCapacity), "changed-value-cap-B")
	b.ReportMetric(float64(shared), "frame-root-shared-values")
}

// BenchmarkNativePrepareAttributesCallbacks has six cells: 1/16/256 actual
// Namespace.UpdateAttributes callbacks and ordinary public Put controls with
// exactly the same inode keys and encoded values. Namespace Save/Open, encoding,
// callback capture, contexts/keys/expected state and all old/new-root, immutable
// frame and retained-capacity checks are outside the timer. Each iteration
// starts at the same actual-Put-built 100k empty-file root and retains only its
// last result. Timed work is prepareUpdates only; it excludes Namespace publish,
// queue admission/batching, WAL encoding/I/O, fsync and FUSE. B/op describes
// temporary allocation, while the separate capacity metrics describe the last
// tree's slice capacities and must not be interpreted as RSS or in-use heap.
// No performance assertion or candidate-private method appears in this source.
func BenchmarkNativePrepareAttributesCallbacks(b *testing.B) {
	fixture := nativePrepareAttributesSeed(b)
	for _, count := range []int{1, 16, 256} {
		for _, shape := range []string{"namespace-attributes", "ordinary-put"} {
			b.Run(fmt.Sprintf("%s/callbacks-%d", shape, count), func(b *testing.B) {
				c := nativePrepareAttributesCase(b, fixture, count, shape == "ordinary-put")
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
						b.Fatal("attribute preparation failed", failed, err)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(count), "callbacks/op")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*count), "ns/callback")
				nativePrepareCreateBenchVerify(b, fixture, c, frames, final)
				nativePrepareAttributesRetained(b, fixture, c, frames, final)
			})
		}
	}
}

// BenchmarkNativeAttributesPipelineCallbacks includes the production frontend
// encoding/publication cost as well as preparation: every timed iteration calls
// actual Namespace.UpdateAttributes for its fixed targets, captures exactly that
// group's newly accepted callbacks, and immediately runs real prepareUpdates.
// It reuses one validated small Namespace and the same 100k native input root;
// no Load/rebuild is timed and no callback history is accumulated. The capture
// engine's bounded slice and native update descriptors are allocated beforehand.
// Native and opaque public-Tx controls each cover1/16/256 callbacks. Opaque
// wrappers hide optional methods without replacing the actual public native Put.
// It excludes queue contention, timer batching, WAL/I/O/fsync and FUSE. The last
// group's returned public entries provide untimed independent expected encodings;
// full old/new tree/frame and retained-capacity checks follow the stopped timer.
func BenchmarkNativeAttributesPipelineCallbacks(b *testing.B) {
	fixture := nativePrepareAttributesSeed(b)
	for _, count := range []int{1, 16, 256} {
		for _, opaque := range []bool{false, true} {
			shape := "native"
			if opaque {
				shape = "unknown-tx"
			}
			b.Run(fmt.Sprintf("%s/callbacks-%d", shape, count), func(b *testing.B) {
				ctx := context.Background()
				ns, capture := nativePrepareAttributesCapture(b, count)
				updates := make([]*nativeUpdate, count)
				inodes := make([]uint64, count)
				requests := make([]AttributeUpdate, count)
				stamps := make([]time.Time, count)
				last := make([]Entry, count)
				mode := uint32(0600)
				for index := 0; index < count; index++ {
					updates[index] = &nativeUpdate{ctx: ctx, async: true}
					if opaque {
						callbackIndex := index
						updates[index].fn = func(tx Tx) error { return capture.accepted[callbackIndex](struct{ Tx }{Tx: tx}) }
					}
					inodes[index] = nativePrepareBenchEntry(50000 + index).Inode
					stamps[index] = time.Unix(1700000000, int64(index+1)).UTC()
					requests[index] = AttributeUpdate{Mode: &mode, ModTime: &stamps[index]}
				}
				engine := &NativeEngine{frameBudget: nativeMaxPayload}
				var frames []nativePreparedBatch
				var final *nativeNode
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					clear(capture.accepted)
					capture.accepted = capture.accepted[:0]
					mode = uint32(0600 | ((iteration & 1) << 5))
					for index := 0; index < count; index++ {
						var err error
						last[index], err = ns.UpdateAttributes(ctx, inodes[index], requests[index])
						if err != nil {
							b.Fatal("attribute frontend failed", err)
						}
					}
					if len(capture.accepted) != count {
						b.Fatal("unexpected accepted callback count")
					}
					if !opaque {
						for index, fn := range capture.accepted {
							updates[index].fn = fn
						}
					}
					var failed *nativeUpdate
					var err error
					frames, final, failed, err = engine.prepareUpdates(fixture.root, updates)
					if err != nil || failed != nil {
						b.Fatal("attribute pipeline preparation failed", failed, err)
					}
				}
				b.StopTimer()
				c := nativePrepareCreateBenchCase{root: fixture.root, changed: make(map[string][]byte, count)}
				for index, accepted := range last {
					current, err := ns.Get(inodes[index])
					if err != nil || !reflect.DeepEqual(current, accepted) {
						b.Fatal("last accepted attributes not published", err)
					}
					value := nativePrepareCreateBenchValue(b, accepted)
					key := nativePrepareCreateBenchKey(b, []byte(entriesBucket), inodeKey(inodes[index]))
					c.changed[key] = value
					c.wantOps = append(c.wantOps, nativeMutation{key: key, value: value})
				}
				b.ReportMetric(float64(count), "callbacks/op")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*count), "ns/callback")
				nativePrepareCreateBenchVerify(b, fixture, c, frames, final)
				nativePrepareAttributesRetained(b, fixture, c, frames, final)
			})
		}
	}
}
