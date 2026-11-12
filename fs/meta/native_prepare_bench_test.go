package meta

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"
)

type nativePrepareBenchFixture struct {
	root   *nativeNode
	values map[string][]byte
}

func nativePrepareBenchSeed(b *testing.B) nativePrepareBenchFixture {
	b.Helper()
	fixture := nativePrepareBenchFixture{values: make(map[string][]byte, 200_001)}
	var owner nativeTreeOwner
	add := func(bucket, key, value []byte) {
		encoded, err := nativeKey(bucket, key)
		if err != nil {
			b.Fatal(err)
		}
		fixture.values[encoded] = value
		fixture.root = owner.put(fixture.root, encoded, value)
	}
	for index := 0; index < 100_000; index++ {
		entry := nativePrepareBenchEntry(index)
		value, err := encodeEntryMetadata(entry)
		if err != nil {
			b.Fatal(err)
		}
		add([]byte(entriesBucket), inodeKey(entry.Inode), value)
		add([]byte(dentriesBucket), dentryKey(1, entry.Name), inodeKey(entry.Inode))
	}
	parent := Entry{Inode: 1, Kind: KindDirectory, Mode: 0755}
	value, err := encodeEntryMetadata(parent)
	if err != nil {
		b.Fatal(err)
	}
	add([]byte(entriesBucket), inodeKey(1), value)
	return fixture
}

func nativePrepareBenchEntry(index int) Entry {
	return Entry{Inode: uint64(index + 2), Parent: 1, Name: fmt.Sprintf("file-%06d", index), Kind: KindFile, Mode: 0644}
}

// BenchmarkNativePrepareCallbacks isolates callback preparation CPU/allocations.
// The captured fixture contains 100k empty files (inode+dentry) and one parent.
// Every iteration starts at the same root, invokes exactly 1/4/16/256 callbacks,
// and retains only that iteration's final result. single-put updates one inode;
// unlink-three-ops deletes its inode, updates the shared parent's metadata, and
// deletes its dentry, matching empty-file final unlink without xattrs/history.
// Most controls prepare accepted async callbacks; two one-callback sync controls
// check the small synchronous shape. This file compiles unchanged on the base.
// Fixture/expected-record construction and full result/old-root checks are not
// timed. ns/op and allocs/op describe one complete callback group, not one API.
// Queue admission, timers, WAL encoding/I/O, fsync and FUSE are all excluded.
func BenchmarkNativePrepareCallbacks(b *testing.B) {
	fixture := nativePrepareBenchSeed(b)
	for _, count := range []int{1, 4, 16, 256} {
		shapes := []string{"single-put", "unlink-three-ops"}
		if count == 1 {
			shapes = append(shapes, "sync-single-put", "sync-unlink-three-ops")
		}
		for _, shape := range shapes {
			b.Run(fmt.Sprintf("callbacks-%d/%s", count, shape), func(b *testing.B) {
				async := shape != "sync-single-put" && shape != "sync-unlink-three-ops"
				unlink := shape == "unlink-three-ops" || shape == "sync-unlink-three-ops"
				updates := make([]*nativeUpdate, count)
				changed := make(map[string][]byte)
				removed := make(map[string]bool)
				for index := range updates {
					entry := nativePrepareBenchEntry(50_000 + index)
					entry.ChangeTime = time.Unix(1_700_000_000, int64(index+1))
					entry.Mode = 0600
					if unlink {
						entry = Entry{Inode: 1, Kind: KindDirectory, Mode: 0755, ModTime: entry.ChangeTime, ChangeTime: entry.ChangeTime}
					}
					value, err := encodeEntryMetadata(entry)
					if err != nil {
						b.Fatal(err)
					}
					file := nativePrepareBenchEntry(50_000 + index)
					inode, dentry := inodeKey(file.Inode), dentryKey(1, file.Name)
					key := inodeKey(entry.Inode)
					encoded, _ := nativeKey([]byte(entriesBucket), key)
					changed[encoded] = value
					if unlink {
						encoded, _ = nativeKey([]byte(entriesBucket), inode)
						removed[encoded] = true
						encoded, _ = nativeKey([]byte(dentriesBucket), dentry)
						removed[encoded] = true
					}
					updates[index] = &nativeUpdate{ctx: context.Background(), async: async, fn: func(tx Tx) error {
						if unlink {
							if err := tx.Delete([]byte(entriesBucket), inode); err != nil {
								return err
							}
						}
						if err := tx.Put([]byte(entriesBucket), key, value); err != nil {
							return err
						}
						if unlink {
							return tx.Delete([]byte(dentriesBucket), dentry)
						}
						return nil
					}}
				}
				engine := &NativeEngine{frameBudget: nativeMaxPayload}
				var frames []nativePreparedBatch
				var final *nativeNode
				b.ReportAllocs()
				b.ResetTimer()
				for iteration := 0; iteration < b.N; iteration++ {
					var failed *nativeUpdate
					var err error
					frames, final, failed, err = engine.prepareUpdates(fixture.root, updates)
					if err != nil || failed != nil {
						b.Fatal("prepare callback failed", failed, err)
					}
				}
				b.StopTimer()
				operations := count
				if unlink {
					operations *= 3
				}
				if len(frames) != 1 || len(frames[0].ops) != operations {
					b.Fatal("unexpected prepared frame/operation count")
				}
				b.ReportMetric(float64(count), "callbacks/op")
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*count), "ns/callback")
				// Check every original key, both in the still-published seed and
				// in the prepared result, outside the preparation timer.
				for key, original := range fixture.values {
					if value, ok := nativeGet(fixture.root, key); !ok || !bytes.Equal(value, original) {
						b.Fatal("prepare mutated the old fixture")
					}
					got, exists := nativeGet(final, key)
					want := original
					if replacement, ok := changed[key]; ok {
						want = replacement
					}
					if removed[key] {
						if exists {
							b.Fatal("removed fixture key survived")
						}
					} else if !exists || !bytes.Equal(got, want) {
						b.Fatal("prepared fixture value missing/incorrect")
					}
				}
				iterator := nativeSeek(final, "")
				records := 0
				for node := iterator.next(); node != nil; node = iterator.next() {
					records++
					if _, known := fixture.values[node.key]; !known {
						b.Fatal("prepared an unexpected fixture key")
					}
				}
				if records != len(fixture.values)-len(removed) {
					b.Fatal("unexpected final fixture record count", records)
				}
			})
		}
	}
}
