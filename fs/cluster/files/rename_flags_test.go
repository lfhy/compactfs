package files

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteRenameFlagsKeepOpenInodesAndEnforceRoles(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), staged, 4096)
			writer, peer, reader := fixture.dial("writer", nil), fixture.dial("writer", nil), fixture.dial("reader", nil)
			ctx := context.Background()
			left, err := writer.CreateData(ctx, 1, "left", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer left.Close(ctx)
			right, err := peer.CreateData(ctx, 1, "right", 0)
			if err != nil {
				t.Fatal(err)
			}
			defer right.Close(ctx)
			if _, err := left.WriteAt(ctx, []byte("left data"), 0); err != nil {
				t.Fatal(err)
			}
			if _, err := right.WriteAt(ctx, []byte("right data"), 0); err != nil {
				t.Fatal(err)
			}
			requirePermissionDenied(t, reader.RenameEntryFlags(ctx, 1, "left", 1, "right", meta.RenameExchange))
			requirePermissionDenied(t, reader.RenameEntryFlags(ctx, 1, "left", 1, "new", meta.RenameNoReplace))
			if err := writer.RenameEntryFlags(ctx, 1, "left", 1, "right", meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
				t.Fatalf("no replace: %v", err)
			}
			if err := writer.RenameEntryFlags(ctx, 1, "left", 1, "missing", meta.RenameExchange); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("missing exchange target: %v", err)
			}
			if err := writer.RenameEntryFlags(ctx, 1, "left", 1, "right", 3); !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("invalid flags: %v", err)
			}
			if err := writer.RenameEntryFlags(ctx, 1, "left", 1, "right", meta.RenameExchange); err != nil {
				t.Fatal(err)
			}
			for name, want := range map[string]uint64{"left": right.Inode(), "right": left.Inode()} {
				entry, err := reader.Lookup(ctx, 1, name)
				if err != nil || entry.Inode != want || entry.Nlink != 1 {
					t.Fatalf("exchanged name: %+v %v", entry, err)
				}
			}
			if _, err := left.WriteAt(ctx, []byte("FD"), 0); err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len("left data"))
			if _, err := left.ReadAt(ctx, got, 0); err != nil || string(got) != "FDft data" {
				t.Fatalf("old handle ownership: %q %v", got, err)
			}
			if err := peer.RenameEntryFlags(ctx, 1, "left", 1, "new", meta.RenameNoReplace); err != nil {
				t.Fatal(err)
			}
			dir, err := writer.Create(ctx, 1, "tree", meta.KindDirectory, 0700, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			child, err := writer.Create(ctx, dir.Inode, "child", meta.KindFile, 0600, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.RenameEntryFlags(ctx, 1, "tree", 1, "right", meta.RenameExchange); err != nil {
				t.Fatal(err)
			}
			if e, err := reader.Lookup(ctx, dir.Inode, "child"); err != nil || e.Inode != child.Inode {
				t.Fatalf("mixed exchange lost subtree: %+v %v", e, err)
			}
		})
	}
}

func TestDirectLeaseBlocksEitherSideOfExchange(t *testing.T) {
	f := newDirectFixture(t, false)
	ctx := context.Background()
	left, err := f.client.CreateData(ctx, 1, "left", 0)
	if err != nil {
		t.Fatal(err)
	}
	right, err := f.peer.CreateData(ctx, 1, "right", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer right.Close(ctx)
	if _, err := left.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: 4}); err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2]string{{"left", "right"}, {"right", "left"}} {
		if err := f.peer.RenameEntryFlags(ctx, 1, pair[0], 1, pair[1], meta.RenameExchange); !errors.Is(err, syscall.EAGAIN) {
			t.Fatalf("exchange escaped direct lease %v: %v", pair, err)
		}
	}
	if err := f.peer.RenameEntryFlags(ctx, 1, "left", 1, "missing", meta.RenameNoReplace); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("no replace escaped source lease: %v", err)
	}
	if err := f.peer.RenameEntryFlags(ctx, 1, "left", 1, "right", meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("no replace should check existing destination before lease: %v", err)
	}
	for name, want := range map[string]uint64{"left": left.Inode(), "right": right.Inode()} {
		if e, err := f.peer.Lookup(ctx, 1, name); err != nil || e.Inode != want {
			t.Fatalf("lease conflict moved name: %+v %v", e, err)
		}
	}
	if err := left.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.peer.RenameEntryFlags(ctx, 1, "left", 1, "right", meta.RenameExchange); err != nil {
		t.Fatalf("exchange after lease release: %v", err)
	}
}
