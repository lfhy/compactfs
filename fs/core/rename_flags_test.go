package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestExchangeKeepsOpenDataQuotaAndDirectorySubtrees(t *testing.T) {
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staged=%t", kind, staged), func(t *testing.T) {
				ctx := context.Background()
				root := t.TempDir()
				raw := ""
				if staged {
					raw = filepath.Join(root, "raw")
				}
				f, closeFS := openAttributesMetadataFS(t, meta.Options{Path: filepath.Join(root, "metadata"), Engine: kind, CacheBytes: 8 << 20}, backend.NewMemory(), raw)
				files := make([]*File, 2)
				images := [][]byte{bytes.Repeat([]byte("source"), 1111), bytes.Repeat([]byte("target"), 777)}
				for i, name := range []string{"source", "target"} {
					var err error
					files[i], err = f.CreateFile(ctx, 1, name, 0)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := files[i].WriteAt(ctx, images[i], 0); err != nil {
						t.Fatal(err)
					}
				}
				usage := f.quota.UsageBytes()
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "target", meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
					t.Fatalf("no replace existing: %v", err)
				}
				if _, err := f.Link(ctx, files[0].Inode(), 1, "alias"); err != nil {
					t.Fatal(err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "alias", meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
					t.Fatalf("no replace alias: %v", err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "alias", meta.RenameExchange); err != nil {
					t.Fatal(err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "target", meta.RenameExchange); err != nil {
					t.Fatal(err)
				}
				for i, name := range []string{"target", "source"} {
					entry, err := f.Lookup(ctx, 1, name)
					if err != nil || entry.Inode != files[i].Inode() || entry.Nlink != uint32(2-i) {
						t.Fatalf("exchanged name: %+v %v", entry, err)
					}
					if attr, err := files[i].Stat(ctx); err != nil || attr.Size != int64(len(images[i])) {
						t.Fatalf("exchanged FD attributes: %+v %v", attr, err)
					}
					// Writes queued before and after the exchange must retain the inode,
					// and later publishing must not restore either old pathname.
					if _, err := files[i].WriteAt(ctx, []byte("FD"), 1); err != nil {
						t.Fatal(err)
					}
					copy(images[i][1:], "FD")
					got := make([]byte, len(images[i]))
					if _, err := files[i].ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, images[i]) {
						t.Fatalf("old FD changed ownership: %v", err)
					}
					if err := files[i].Close(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if f.quota.UsageBytes() != usage || len(f.namespace.OrphanInodes()) != 0 {
					t.Fatalf("exchange retired an inode: quota=%d want=%d orphans=%v", f.quota.UsageBytes(), usage, f.namespace.OrphanInodes())
				}
				dir, err := f.Create(ctx, 1, "tree", meta.KindDirectory, 0700, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				child, err := f.Create(ctx, dir.Inode, "child", meta.KindFile, 0600, 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				ref, err := f.RetainInode(ctx, dir.Inode)
				if err != nil {
					t.Fatal(err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "tree", 1, "target", meta.RenameExchange); err != nil {
					t.Fatal(err)
				}
				if e, err := f.Lookup(ctx, dir.Inode, "child"); err != nil || e.Inode != child.Inode {
					t.Fatalf("mixed type exchange lost subtree: %+v %v", e, err)
				}
				if e, err := f.GetAttr(ctx, dir.Inode); err != nil || e.Parent != 1 || e.Name != "target" || e.Nlink == 0 {
					t.Fatalf("directory owner lost: %+v %v", e, err)
				}
				if err := ref.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if f.quota.UsageBytes() != usage || len(f.namespace.OrphanInodes()) != 0 {
					t.Fatal("mixed exchange altered quota or orphan state")
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

func TestExchangeHistoryProtectsBothActualPaths(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, mode := range []string{"backend", "journal"} {
			t.Run(engine+"/"+mode, func(t *testing.T) {
				ctx := context.Background()
				f := newHistoryFixture(t, mode == "journal", option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}), option.WithHistory(option.HistoryConfig{Mode: mode}))
				images := [][]byte{[]byte("original source image"), []byte("original target image")}
				for i, name := range []string{"source", "target"} {
					file, err := f.CreateFile(ctx, 1, name, 0)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := file.WriteAt(ctx, images[i], 0); err != nil {
						t.Fatal(err)
					}
					if err := file.CloseLocal(ctx); err != nil {
						t.Fatal(err)
					}
				}
				before, err := f.HistoryVersions(ctx, meta.HistoryQuery{Recursive: true, Path: "/"})
				if err != nil {
					t.Fatal(err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "target", meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
					t.Fatal(err)
				}
				after, err := f.HistoryVersions(ctx, meta.HistoryQuery{Recursive: true, Path: "/"})
				if err != nil || len(after) != len(before) {
					t.Fatalf("rejected no replace recorded history: %d/%d %v", len(before), len(after), err)
				}
				if err := f.RenameEntryFlags(ctx, 1, "source", 1, "target", meta.RenameExchange); err != nil {
					t.Fatal(err)
				}
				for i, name := range []string{"source", "target"} {
					versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/" + name})
					if err != nil || len(versions) == 0 {
						t.Fatalf("missing exchange preimage: %v", err)
					}
					v := versions[len(versions)-1]
					if v.Operation != "exchange" || v.Entry.Name != name || v.Path != "/"+name {
						t.Fatalf("wrong preimage path: %+v", v)
					}
					for _, ref := range v.Entry.Chunks {
						if ref.Codec == chunk.StagedCodec {
							t.Fatal("history retained a raw-cache dependency")
						}
					}
					restored, err := f.RestoreVersion(ctx, v.ID, 1, "restored-"+name, false)
					if err != nil {
						t.Fatal(err)
					}
					readHistoryFile(t, f, restored.Inode, images[i])
					current, err := f.Lookup(ctx, 1, name)
					if err != nil {
						t.Fatal(err)
					}
					readHistoryFile(t, f, current.Inode, images[1-i])
				}
			})
		}
	}
}
