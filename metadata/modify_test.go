package metadata

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/lfhy/compactfs/chunk"
)

func TestModifyUsesLatestEntryAndRollsBackCallbackFailure(t *testing.T) {
	ctx := context.Background()
	ns, err := OpenNamespace(ctx, NewMemoryEngine())
	if err != nil {
		t.Fatal(err)
	}
	entry, err := ns.Create(ctx, 1, "file", KindFile, 0o644, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	entry.Chunks = []chunk.Ref{{Hash: "original"}}
	if err := ns.Update(ctx, entry); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("abort")
	if _, err := ns.Modify(ctx, entry.Inode, func(current *Entry) error { current.Chunks[0].Hash = "corrupt"; return failed }); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := ns.Modify(ctx, entry.Inode, func(current *Entry) error { current.Size++; return nil }); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	got, ref, err := ns.GetChunk(entry.Inode, 0)
	if err != nil || got.Size != 200 || got.Chunks != nil || ref.Hash != "original" {
		t.Fatalf("atomic mutation or bounded lookup: %+v %+v %v", got, ref, err)
	}
}

func TestChunkIndexUpdatesPersistAndRejectStaleReplacement(t *testing.T) {
	ctx := context.Background()
	engine, err := OpenLog(t.TempDir()+"/metadata.log", LogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	ns, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := ns.Create(ctx, 1, "indexed", KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	a := chunk.Ref{Hash: "a", RawSize: 1024, StoredSize: 1024, Codec: chunk.StagedCodec}
	b := chunk.Ref{Hash: "b", RawSize: 1024, StoredSize: 1024, Codec: chunk.StagedCodec}
	if _, err := ns.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{Size: 2048, Count: 2, Index: 1, Ref: a}); err != nil {
		t.Fatal(err)
	}
	if err := ns.Rename(ctx, entry.Inode, 1, "renamed"); err != nil {
		t.Fatal(err)
	}
	if _, err := ns.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{Size: 2048, Count: 2, Index: 1, Ref: b}); err != nil {
		t.Fatal(err)
	}
	if replaced, err := ns.ReplaceChunk(ctx, entry.Inode, 1, a, chunk.Ref{Hash: "stale"}); err != nil || replaced {
		t.Fatal("stale index replaced new data")
	}
	c := b
	c.Codec = "raw"
	if replaced, err := ns.ReplaceChunk(ctx, entry.Inode, 1, b, c); err != nil || !replaced {
		t.Fatal("current index not replaced")
	}
	reloaded, err := OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	got, ref, err := reloaded.GetChunk(entry.Inode, 1)
	if err != nil || got.Name != "renamed" || got.Size != 2048 || ref != c {
		t.Fatalf("index reload: %+v %+v %v", got, ref, err)
	}
	if _, err := ns.UpdateFileChunk(ctx, entry.Inode, FileChunkUpdate{Size: 0, Count: 0, Index: -1}); err != nil {
		t.Fatal(err)
	}
	reloaded, err = OpenNamespace(ctx, engine)
	if err != nil {
		t.Fatal(err)
	}
	got, err = reloaded.Get(entry.Inode)
	if err != nil || got.Size != 0 || len(got.Chunks) != 0 {
		t.Fatalf("truncated index survived replay: %+v %v", got, err)
	}
}
