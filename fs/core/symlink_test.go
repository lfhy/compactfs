package core

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestResolveSymlinkPathsAndAliases(t *testing.T) {
	ctx := context.Background()
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			fs := fileFixture(t, staged)
			mkdir := func(parent uint64, name string) meta.Entry {
				t.Helper()
				e, err := fs.Create(ctx, parent, name, meta.KindDirectory, 0755, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				return e
			}
			a, b := mkdir(1, "a"), mkdir(1, "b")
			c := mkdir(b.Inode, "c")
			fileA, err := fs.Create(ctx, a.Inode, "target", meta.KindFile, 0600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			fileB, err := fs.Create(ctx, b.Inode, "target", meta.KindFile, 0600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			link, err := fs.Symlink(ctx, a.Inode, "link", "target", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.Link(ctx, link.Inode, b.Inode, "link"); err != nil {
				t.Fatal(err)
			}
			for name, want := range map[string]uint64{"/a/link": fileA.Inode, "/b/link": fileB.Inode} {
				r, err := ResolvePath(ctx, fs, name, PathOptions{FollowFinal: true})
				if err != nil || r.Entry.Inode != want {
					t.Fatal(name, r, err)
				}
			}
			if _, err := fs.Symlink(ctx, a.Inode, "dir", "/b/c", 0, 0); err != nil {
				t.Fatal(err)
			}
			r, err := ResolvePath(ctx, fs, "/a/dir/..", PathOptions{FollowFinal: true})
			if err != nil || r.Entry.Inode != b.Inode {
				t.Fatal("link/.. was lexically cleaned", r, err)
			}
			r, err = ResolvePath(ctx, fs, "/a/dir/./", PathOptions{FollowFinal: true})
			if err != nil || r.Entry.Inode != c.Inode {
				t.Fatal(r, err)
			}
			r, err = ResolvePath(ctx, fs, "/a/link", PathOptions{})
			if err != nil || r.Entry.Kind != meta.KindSymlink || r.Entry.Inode != link.Inode {
				t.Fatal(r, err)
			}
			if _, err := ResolvePath(ctx, fs, "/a/link/..", PathOptions{FollowFinal: true}); !errors.Is(err, syscall.ENOTDIR) {
				t.Fatal("file/..", err)
			}
			if _, err := fs.Symlink(ctx, 1, "dangling", "/b/new", 0, 0); err != nil {
				t.Fatal(err)
			}
			r, err = ResolvePath(ctx, fs, "dangling", PathOptions{FollowFinal: true, AllowMissingFinal: true})
			if err != nil || !r.Missing || r.Parent != b.Inode || r.Name != "new" {
				t.Fatal(r, err)
			}
			if _, err := fs.OpenData(ctx, link.Inode); !errors.Is(err, syscall.ELOOP) {
				t.Fatal("symlink entered regular data pipeline", err)
			}
			if fs.quota.UsageBytes() != 0 || len(fs.stagedFiles) != 0 {
				t.Fatal("symlink allocated payload state")
			}
			for i := MaxSymlinkTraversals; i >= 0; i-- {
				target := fmt.Sprintf("chain-%d", i+1)
				if i == MaxSymlinkTraversals {
					target = "b/target"
				}
				if _, err := fs.Symlink(ctx, 1, fmt.Sprintf("chain-%d", i), target, 0, 0); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := ResolvePath(ctx, fs, "chain-1", PathOptions{FollowFinal: true}); err != nil {
				t.Fatal("40 link path rejected", err)
			}
			if _, err := ResolvePath(ctx, fs, "chain-0", PathOptions{FollowFinal: true}); !errors.Is(err, syscall.ELOOP) {
				t.Fatal("41 link path accepted", err)
			}
			if _, err := fs.Symlink(ctx, 1, "self", "self", 0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := ResolvePath(ctx, fs, "self", PathOptions{FollowFinal: true}); !errors.Is(err, syscall.ELOOP) {
				t.Fatal(err)
			}
		})
	}
}

func TestSymlinkHistoryRestoresTargetWithoutPayload(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"backend", "journal"} {
		t.Run(mode, func(t *testing.T) {
			fs := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}))
			link, err := fs.Symlink(ctx, 1, "link", "../dangling/\xff", 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			version, err := fs.CheckpointFile(ctx, link.Inode, "symlink")
			if err != nil {
				t.Fatal(err)
			}
			if err := fs.Unlink(ctx, 1, "link", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			restored, err := fs.RestoreVersion(ctx, version.ID, 1, "restored", false)
			if err != nil {
				t.Fatal(err)
			}
			if target, err := fs.Readlink(ctx, restored.Inode); err != nil || target != "../dangling/\xff" || restored.Size != link.Size || len(restored.Chunks) != 0 {
				t.Fatal(target, restored, err)
			}
		})
	}
}
