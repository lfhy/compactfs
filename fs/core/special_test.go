package core

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestSpecialInodesHaveAttributesWithoutDataState(t *testing.T) {
	ctx := context.Background()
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			f := fileFixture(t, staged)
			for _, kind := range []meta.Kind{meta.KindSocket, meta.KindFIFO} {
				name := fmt.Sprint(kind)
				entry, err := f.Create(ctx, 1, name, kind, 0140600, 12, 34)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.Open(entry.Inode); !errors.Is(err, syscall.EINVAL) {
					t.Fatalf("special Open: %v", err)
				}
				if _, err := f.OpenFile(ctx, 1, name); !errors.Is(err, syscall.EINVAL) {
					t.Fatalf("special OpenFile: %v", err)
				}
				if _, err := f.OpenData(ctx, entry.Inode); !errors.Is(err, syscall.EINVAL) {
					t.Fatalf("special OpenData: %v", err)
				}
				mode, uid, gid := uint32(0140640), uint32(1001), uint32(1002)
				mtime := time.Unix(1700000000, 123456).UTC()
				got, err := f.SetAttr(ctx, entry.Inode, AttrUpdate{Mode: &mode, UID: &uid, GID: &gid, ModTime: &mtime})
				if err != nil || got.Kind != kind || got.Mode != 0640 || got.UID != uid || got.GID != gid || !got.ModTime.Equal(mtime) {
					t.Fatalf("special attributes: %+v %v", got, err)
				}
				for _, size := range []int64{0, 1, -1} {
					if _, err := f.SetAttr(ctx, entry.Inode, AttrUpdate{Size: &size}); !errors.Is(err, syscall.EINVAL) {
						t.Fatalf("special resize %d: %v", size, err)
					}
				}
				got, err = f.GetAttr(ctx, entry.Inode)
				if err != nil || got.Size != 0 || len(got.Chunks) != 0 || !got.ModTime.Equal(mtime) {
					t.Fatalf("rejected resize changed attributes: %+v %v", got, err)
				}
				if err := f.Rename(ctx, entry.Inode, 1, name+"-renamed"); err != nil {
					t.Fatal(err)
				}
				if err := f.Remove(ctx, entry.Inode); err != nil {
					t.Fatal(err)
				}
			}
			if got := f.quota.UsageBytes(); got != 0 {
				t.Fatalf("special inodes consumed quota: %d", got)
			}
			if len(f.stagedFiles) != 0 {
				t.Fatal("special inode attribute operations created writeback state")
			}
			objects, err := f.chunks.Backend.List(ctx, "chunks/")
			if err != nil || len(objects) != 0 {
				t.Fatalf("special inodes allocated chunks: %+v %v", objects, err)
			}
			if _, err := f.Create(ctx, 1, "unknown", 255, 0600, 0, 0); Errno(err) != syscall.EINVAL {
				t.Fatalf("invalid inode kind errno: %v", err)
			}
			if _, err := f.OpenData(ctx, 1); !errors.Is(err, syscall.EISDIR) {
				t.Fatalf("directory open errno changed: %v", err)
			}
		})
	}
}

func TestSpecialInodeHistoryAndTreeRestore(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"backend", "journal"} {
		t.Run(mode, func(t *testing.T) {
			f := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}))
			dir, err := f.Create(ctx, 1, "runtime", meta.KindDirectory, 0750, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			original := make(map[string]meta.Entry)
			for name, kind := range map[string]meta.Kind{"daemon.sock": meta.KindSocket, "pipe": meta.KindFIFO} {
				entry, err := f.Create(ctx, dir.Inode, name, kind, 0640, 12, 34)
				if err != nil {
					t.Fatal(err)
				}
				original[name] = entry
			}
			versions := make(map[string]meta.HistoryVersion)
			if err := f.CheckpointTree(ctx, dir.Inode, "specials", func(v meta.HistoryVersion) error {
				versions[v.Entry.Name] = v
				return nil
			}); err != nil || len(versions) != 3 {
				t.Fatalf("special tree checkpoint: %+v %v", versions, err)
			}
			cutoff := time.Now().UTC()
			if err := f.Remove(ctx, original["daemon.sock"].Inode); err != nil {
				t.Fatal(err)
			}
			if err := f.Rename(ctx, original["pipe"].Inode, 1, "moved-pipe"); err != nil {
				t.Fatal(err)
			}
			copied, err := f.RestoreHistory(ctx, HistoryRestoreOptions{Path: "/runtime", To: "/copy", At: cutoff, Recursive: true})
			if err != nil || copied.Completed != 3 {
				t.Fatalf("restore special tree: %+v %v", copied, err)
			}
			copyDir, err := f.Lookup(ctx, 1, "copy")
			if err != nil {
				t.Fatal(err)
			}
			for name, expected := range original {
				got, err := f.Lookup(ctx, copyDir.Inode, name)
				if err != nil || got.Kind != expected.Kind || got.Mode != expected.Mode || got.UID != expected.UID || got.GID != expected.GID || got.Size != 0 || len(got.Chunks) != 0 || got.Inode == expected.Inode {
					t.Fatalf("restored special %s: %+v %v", name, got, err)
				}
				if _, err := f.OpenData(ctx, got.Inode); !errors.Is(err, syscall.EINVAL) {
					t.Fatalf("tree restore changed special inode to data file: %v", err)
				}
			}
			restored, err := f.RestoreVersion(ctx, versions["daemon.sock"].ID, 1, "restored.sock", false)
			if err != nil || restored.Kind != meta.KindSocket || restored.Size != 0 || len(restored.Chunks) != 0 {
				t.Fatalf("restore single socket: %+v %v", restored, err)
			}
			regular, err := f.CreateFile(ctx, 1, "replace-file", 128)
			if err != nil {
				t.Fatal(err)
			}
			if err := regular.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Rename(ctx, restored.Inode, 1, "replace-file"); err != nil {
				t.Fatal(err)
			}
			if f.quota.UsageBytes() != 0 {
				t.Fatal("socket replacing a regular file retained its logical quota")
			}
			for inode := range f.stagedFiles {
				entry, err := f.GetAttr(ctx, inode)
				if err == nil && entry.Kind != meta.KindFile {
					t.Fatalf("history allocated special writeback state: %+v", entry)
				}
			}
		})
	}
}
