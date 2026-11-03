package core

import (
	"context"
	"errors"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRenameReplacementReleasesQuotaAndPreservesSource(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct"
		if staged {
			name = "staged"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			storage := fileFixture(t, staged)
			var source uint64
			for _, name := range []string{"source", "target"} {
				file, err := storage.CreateFile(ctx, 1, name, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt(ctx, []byte(name), 0); err != nil {
					t.Fatal(err)
				}
				if name == "source" {
					source = file.Inode()
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := storage.Rename(ctx, source, 1, "target"); err != nil {
				t.Fatal(err)
			}
			if got := storage.quota.UsageBytes(); got != int64(len("source")) {
				t.Fatalf("replacement quota: %d", got)
			}
			if _, err := storage.Namespace().Lookup(1, "source"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatal(err)
			}
			file, err := storage.OpenFile(ctx, 1, "target")
			if err != nil {
				t.Fatal(err)
			}
			data := make([]byte, len("source"))
			if _, err := file.ReadAt(ctx, data, 0); err != nil || string(data) != "source" {
				t.Fatalf("replacement content: %q %v", data, err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}
