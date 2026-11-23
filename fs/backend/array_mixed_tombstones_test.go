package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"testing"
)

// The fixture produces both live records and tombstones through ordinary
// Array operations on real Local members, then explicitly replays those saved
// records to model divergent replicas from an older writer or interrupted
// recovery. Replaying a record here does not prove old-writer interoperability.
type mixedTombstoneFixture struct {
	array   *Array
	members []*Local
	indices []int
	key     string
	liveA   []byte
	tombA   []byte
	tombB   []byte
}

func newMixedTombstoneFixture(t *testing.T) *mixedTombstoneFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	opts := ArrayOptions{ID: "mixed-tombstones", Level: "raid1", TempDir: t.TempDir()}
	members := make([]*Local, 3)
	for i := range members {
		local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		members[i] = local
		opts.Members = append(opts.Members, ArrayMember{ID: fmt.Sprintf("member-%d", i), Backend: local})
	}
	a, err := NewArray(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	f := &mixedTombstoneFixture{array: a, members: members, key: "chunks/mixed-tombstones"}
	f.indices = a.members(f.key)
	put := func(data []byte) {
		t.Helper()
		if err := a.Put(ctx, f.key, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	}
	firstPayload := bytes.Repeat([]byte("first representation"), 193)
	put(firstPayload)
	f.liveA = arrayTombstoneRawRecord(t, members[f.indices[0]], f.key)
	record, err := a.parseRecord(f.liveA, f.key)
	if err != nil || record.deleted {
		t.Fatal("invalid first live record")
	}
	// Preserve the actual first-generation parts so a replayed live record is
	// independently backed by valid Local objects, not merely valid metadata.
	parts := make([][]byte, len(f.indices))
	for pos, index := range f.indices {
		r, err := members[index].Get(ctx, record.partKey(pos))
		if err != nil {
			t.Fatal(err)
		}
		parts[pos], err = io.ReadAll(r)
		closeErr := r.Close()
		if err != nil || closeErr != nil {
			t.Fatal("read saved first-generation part failed")
		}
	}
	if err := a.Delete(ctx, f.key); err != nil {
		t.Fatal(err)
	}
	f.tombA = arrayTombstoneRawRecord(t, members[f.indices[0]], f.key)
	put(bytes.Repeat([]byte("second representation"), 197))
	if err := a.Delete(ctx, f.key); err != nil {
		t.Fatal(err)
	}
	f.tombB = arrayTombstoneRawRecord(t, members[f.indices[0]], f.key)
	first, errA := a.parseRecord(f.tombA, f.key)
	second, errB := a.parseRecord(f.tombB, f.key)
	if errA != nil || errB != nil || !first.deleted || !second.deleted || !sameArrayRepresentation(first, record) || sameArrayRepresentation(first, second) {
		t.Fatal("fixture did not produce distinct tombstone representations")
	}
	for pos, index := range f.indices {
		if err := members[index].PutImmutable(ctx, record.partKey(pos), bytes.NewReader(parts[pos]), int64(len(parts[pos]))); err != nil {
			t.Fatal(err)
		}
	}
	f.setRecords(t, f.liveA, f.liveA, f.liveA)
	reader, err := a.Get(ctx, f.key)
	if err != nil {
		t.Fatal("replayed live record did not read back")
	}
	got, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, firstPayload) {
		t.Fatal("replayed live record lacks its complete original data")
	}
	return f
}

func (f *mixedTombstoneFixture) setRecords(t *testing.T, records ...[]byte) {
	t.Helper()
	if len(records) != len(f.indices) {
		t.Fatal("wrong fixture record count")
	}
	for pos, index := range f.indices {
		if err := f.members[index].Put(context.Background(), arrayRecordKey(f.key), bytes.NewReader(records[pos]), int64(len(records[pos]))); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *mixedTombstoneFixture) requireUnchanged(t *testing.T, records ...[]byte) {
	t.Helper()
	for pos, index := range f.indices {
		if got := arrayTombstoneRawRecord(t, f.members[index], f.key); !bytes.Equal(got, records[pos]) {
			t.Fatalf("divergent record changed on member position %d", pos)
		}
	}
}

func (f *mixedTombstoneFixture) snapshotObjects(t *testing.T) []map[string][]byte {
	t.Helper()
	ctx := context.Background()
	snapshot := make([]map[string][]byte, len(f.members))
	for index, member := range f.members {
		objects, err := member.List(ctx, arrayPrefix)
		if err != nil {
			t.Fatal("list Local objects failed")
		}
		snapshot[index] = make(map[string][]byte, len(objects))
		for _, object := range objects {
			r, err := member.Get(ctx, object.Key)
			if err != nil {
				t.Fatal("open Local object failed")
			}
			data, readErr := io.ReadAll(r)
			closeErr := r.Close()
			if readErr != nil || closeErr != nil {
				t.Fatal("read Local object failed")
			}
			snapshot[index][object.Key] = data
		}
	}
	return snapshot
}

func (f *mixedTombstoneFixture) requireDivergence(t *testing.T, records ...[]byte) {
	t.Helper()
	ctx := context.Background()
	f.setRecords(t, records...)
	before := f.snapshotObjects(t)
	for _, operation := range []struct {
		name string
		run  func() error
	}{
		{"get", func() error {
			r, err := f.array.Get(ctx, f.key)
			if r != nil {
				_ = r.Close()
			}
			return err
		}},
		{"stat", func() error { _, err := f.array.Stat(ctx, f.key); return err }},
		{"list", func() error { _, err := f.array.List(ctx, "chunks/"); return err }},
		{"repair", func() error { return f.array.Repair(ctx, f.key) }},
		{"put", func() error { return f.array.Put(ctx, f.key, bytes.NewReader([]byte("replacement")), 11) }},
		{"put-immutable", func() error { return f.array.PutImmutable(ctx, f.key, bytes.NewReader([]byte("replacement")), 11) }},
		{"delete", func() error { return f.array.Delete(ctx, f.key) }},
	} {
		err := operation.run()
		if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, ErrArrayRecordDivergence) {
			t.Fatalf("%s accepted distinct tombstones: %v", operation.name, err)
		}
		f.requireUnchanged(t, records...)
		if !reflect.DeepEqual(before, f.snapshotObjects(t)) {
			t.Fatalf("%s changed Local objects after rejecting divergence", operation.name)
		}
	}
}

func TestArrayDistinctTombstonesFailClosedInEveryMemberOrder(t *testing.T) {
	f := newMixedTombstoneFixture(t)
	for _, order := range []struct {
		name    string
		records [][]byte
	}{
		{"tA-tB-liveA", [][]byte{f.tombA, f.tombB, f.liveA}},
		{"tA-liveA-tB", [][]byte{f.tombA, f.liveA, f.tombB}},
		{"liveA-tA-tB", [][]byte{f.liveA, f.tombA, f.tombB}},
		{"tB-tA-liveA", [][]byte{f.tombB, f.tombA, f.liveA}},
		{"tB-liveA-tA", [][]byte{f.tombB, f.liveA, f.tombA}},
		{"liveA-tB-tA", [][]byte{f.liveA, f.tombB, f.tombA}},
		{"tA-tB-tA", [][]byte{f.tombA, f.tombB, f.tombA}},
		{"tB-tA-tB", [][]byte{f.tombB, f.tombA, f.tombB}},
	} {
		t.Run(order.name, func(t *testing.T) { f.requireDivergence(t, order.records...) })
	}
}

func TestArrayRepeatedMatchingTombstonesStillHideSameLiveRecord(t *testing.T) {
	f := newMixedTombstoneFixture(t)
	ctx := context.Background()
	f.setRecords(t, f.tombA, f.tombA, f.liveA)
	if r, err := f.array.Get(ctx, f.key); !errors.Is(err, ErrNotFound) || r != nil {
		if r != nil {
			_ = r.Close()
		}
		t.Fatalf("matching partial deletion must remain not found: %v", err)
	}
	if err := f.array.Repair(ctx, f.key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("matching partial tombstone did not converge: %v", err)
	}
	f.requireUnchanged(t, f.tombA, f.tombA, f.tombA)
}
