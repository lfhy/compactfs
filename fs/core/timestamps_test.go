package core

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestPendingWriteTimesSurviveLinkAndExplicitTimes(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staging=%t", staged), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			storage := fileFixture(t, staged)
			gate, entered := make(chan struct{}), make(chan struct{}, 1)
			var once sync.Once
			release := func() { once.Do(func() { close(gate) }) }
			storage.chunks.Codec = &gatedCodec{Codec: codec.Raw{}, gate: gate, entered: entered}
			file, err := storage.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { release(); _ = file.Close(context.Background()) })
			checkLookup := func(name string, want meta.Entry) {
				t.Helper()
				got, err := storage.Lookup(ctx, 1, name)
				if err != nil || got.Name != name || got.Parent != 1 || got.Inode != file.Inode() || got.Size != want.Size || got.Nlink != want.Nlink || !got.ModTime.Equal(want.ModTime) || !got.ChangeTime.Equal(want.ChangeTime) || !got.AccessTime.Equal(want.AccessTime) || got.Chunks != nil {
					t.Fatalf("lookup %s behind pending write: got %+v, want %+v, error %v", name, got, want, err)
				}
			}
			data := bytes.Repeat([]byte("x"), 2048)
			if _, err := file.WriteAt(ctx, data, 0); err != nil {
				t.Fatal(err)
			}
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			pending, err := file.Stat(ctx)
			if err != nil || pending.ModTime.IsZero() || !pending.ModTime.Equal(pending.ChangeTime) {
				t.Fatalf("pending write times: %+v, %v", pending, err)
			}
			checkLookup("file", pending)
			linked, err := storage.Link(ctx, file.Inode(), 1, "alias")
			if err != nil || !linked.ChangeTime.After(pending.ChangeTime) || !linked.ModTime.Equal(pending.ModTime) {
				t.Fatalf("link must change ctime while preserving pending mtime: %+v, %v", linked, err)
			}
			checkLookup("file", linked)
			checkLookup("alias", linked)
			want := linked
			if staged {
				atime, mtime := time.Unix(0, 0).UTC(), time.Date(2500, 1, 2, 3, 4, 5, 123456789, time.UTC)
				want, err = file.SetAttr(ctx, AttrUpdate{AccessTime: &atime, ModTime: &mtime})
				if err != nil || !want.AccessTime.Equal(atime) || !want.ModTime.Equal(mtime) || !want.ChangeTime.After(linked.ChangeTime) {
					t.Fatalf("explicit times behind pending jobs: %+v, %v", want, err)
				}
				checkLookup("file", want)
				checkLookup("alias", want)
			}
			release()
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			got, err := file.Stat(ctx)
			if err != nil || !got.ModTime.Equal(want.ModTime) || !got.ChangeTime.Equal(want.ChangeTime) || !got.AccessTime.Equal(want.AccessTime) {
				t.Fatalf("delayed completion changed times: got %+v, want %+v, err %v", got, want, err)
			}
			checkLookup("file", got)
			checkLookup("alias", got)
			read := make([]byte, len(data))
			if n, err := file.ReadAt(ctx, read, 0); err != nil || n != len(data) || !bytes.Equal(read, data) {
				t.Fatalf("read after delayed completion: n=%d err=%v", n, err)
			}
			if _, err := file.WriteAt(ctx, nil, 0); err != nil {
				t.Fatal(err)
			}
			after, err := file.Stat(ctx)
			if err != nil || !after.AccessTime.Equal(got.AccessTime) || !after.ModTime.Equal(got.ModTime) || !after.ChangeTime.Equal(got.ChangeTime) {
				t.Fatalf("noatime read or empty write changed times: %+v, %v", after, err)
			}
			if err := file.Truncate(ctx, after.Size); err != nil {
				t.Fatal(err)
			}
			after, err = file.Stat(ctx)
			if err != nil || !after.ChangeTime.After(got.ChangeTime) || after.ModTime.Equal(got.ModTime) {
				t.Fatalf("same-size truncate did not update mtime/ctime: %+v, %v", after, err)
			}
		})
	}
}
