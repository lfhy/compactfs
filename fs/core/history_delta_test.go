package core

import (
	"bytes"
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestHistoryPackedDeltaRestoresSparseCrossWindowOverwrites(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true)
	file, err := f.CreateFile(ctx, 1, "delta", 0)
	if err != nil {
		t.Fatal(err)
	}
	base := bytes.Repeat([]byte("B"), 2300)
	if _, err := file.WriteAt(ctx, base, 0); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	entry, err := f.namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	packed := bytes.Repeat([]byte("12345678"), 90)
	ref, err := f.chunks.Put(ctx, packed)
	if err != nil {
		t.Fatal(err)
	}
	patches := []meta.HistoryPatch{{Offset: 1000, DataOffset: 3, Length: 97, Ref: ref}, {Offset: 1050, DataOffset: 300, Length: 400, Ref: ref}, {Offset: 3200, DataOffset: 0, Length: 30, Ref: ref}}
	want := make([]byte, 3230)
	copy(want, base)
	for _, p := range patches {
		copy(want[p.Offset:p.Offset+p.Length], packed[p.DataOffset:p.DataOffset+p.Length])
	}
	entry.Size = int64(len(want))
	versions, err := f.namespace.Store().RecordHistory(ctx, []meta.HistoryVersion{{Operation: "write", Path: "/delta", Entry: entry, Patches: patches}}, meta.HistoryRetention{})
	if err != nil {
		t.Fatal(err)
	}
	restored, err := f.RestoreVersion(ctx, versions[0].ID, 1, "restored", false)
	if err != nil {
		t.Fatal(err)
	}
	readHistoryFile(t, f, restored.Inode, want)
}
