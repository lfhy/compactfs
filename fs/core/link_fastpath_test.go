package core

import (
	"context"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestLinkReturnsCurrentAttributesForClosedFile(t *testing.T) {
	ctx := context.Background()
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "staged"}[staged], func(t *testing.T) {
			f := fileFixture(t, staged)
			file, err := f.CreateFile(ctx, 1, "source", 0)
			if err != nil {
				t.Fatal(err)
			}
			inode := file.Inode()
			want, err := file.Stat(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			got, err := f.Link(ctx, inode, 1, "alias")
			if err != nil {
				t.Fatal(err)
			}
			if got.Inode != want.Inode || got.Kind != want.Kind || got.Mode != want.Mode || got.UID != want.UID || got.GID != want.GID || got.Size != want.Size || got.Nlink != 2 || got.Parent != 1 || got.Name != "alias" || got.Chunks != nil || got.Xattrs != nil {
				t.Fatalf("link attributes: got=%+v want=%+v", got, want)
			}
		})
	}
}

func TestLinkWithOpenHandleStillMergesPendingAttributes(t *testing.T) {
	ctx := context.Background()
	f := fileFixture(t, true)
	file, err := f.CreateFile(ctx, 1, "source", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close(ctx)
	if _, err := file.WriteAt(ctx, []byte("pending"), 4096); err != nil {
		t.Fatal(err)
	}
	got, err := f.Link(ctx, file.Inode(), 1, "alias")
	if err != nil {
		t.Fatal(err)
	}
	if got.Size != 4103 || got.Nlink != 2 || got.Parent != 1 || got.Name != "alias" {
		t.Fatalf("pending link attributes: %+v", got)
	}
	if got.Kind != meta.KindFile || got.Chunks != nil || got.Xattrs != nil {
		t.Fatalf("pending link payload fields: %+v", got)
	}
}
