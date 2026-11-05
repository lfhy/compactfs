package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestHistoryTreeTimeRestoreAndDryRun(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"backend", "journal"} {
		t.Run(mode, func(t *testing.T) {
			f := newHistoryFixture(t, mode == "journal", option.WithHistory(option.HistoryConfig{Mode: mode}))
			dir, err := f.namespace.Create(ctx, 1, "docs", meta.KindDirectory, 0700, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			sub, err := f.namespace.Create(ctx, dir.Inode, "sub", meta.KindDirectory, 0710, 12, 34)
			if err != nil {
				t.Fatal(err)
			}
			create := func(parent uint64, name, data string) *File {
				t.Helper()
				file, err := f.CreateFile(ctx, parent, name, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := file.WriteAt(ctx, []byte(data), 0); err != nil {
					t.Fatal(err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				return file
			}
			a := create(dir.Inode, "a", "original-a")
			deleted := create(sub.Inode, "deleted", "original-deleted")
			renamed := create(sub.Inode, "renamed", "original-renamed")
			var checkpoints []meta.HistoryVersion
			if err := f.CheckpointTree(ctx, dir.Inode, "wanted", func(v meta.HistoryVersion) error {
				checkpoints = append(checkpoints, v)
				return nil
			}); err != nil || len(checkpoints) != 5 {
				t.Fatal(len(checkpoints), err)
			}
			cutoff := time.Now().UTC()
			file, err := f.OpenFile(ctx, dir.Inode, "a")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("modified-a"), 0); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.Remove(ctx, deleted.Inode()); err != nil {
				t.Fatal(err)
			}
			if err := f.Rename(ctx, renamed.Inode(), 1, "moved"); err != nil {
				t.Fatal(err)
			}
			later := create(dir.Inode, "later", "created-later")
			// This latest post-cutoff checkpoint must never win selection.
			if _, err := f.CheckpointFile(ctx, a.Inode(), "too-new"); err != nil {
				t.Fatal(err)
			}
			opts := HistoryRestoreOptions{Path: "/docs", At: cutoff, To: "/copy", Recursive: true, DryRun: true}
			preview, err := f.RestoreHistory(ctx, opts)
			if err != nil || len(preview.Items) != 5 || preview.Completed != 0 {
				t.Fatal(preview, err)
			}
			if _, err := f.namespace.Lookup(1, "copy"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatal("dry run mutated namespace", err)
			}
			for i, item := range preview.Items {
				if item.Version != checkpoints[i].ID || item.Time.After(cutoff) {
					t.Fatal("wrong version", item, checkpoints[i])
				}
			}
			opts.DryRun = false
			copied, err := f.RestoreHistory(ctx, opts)
			if err != nil || copied.Completed != 5 {
				t.Fatal(copied, err)
			}
			for _, item := range copied.Items {
				if item.Kind == meta.KindFile {
					want := map[string]string{"/docs/a": "original-a", "/docs/sub/deleted": "original-deleted", "/docs/sub/renamed": "original-renamed"}[item.Path]
					readHistoryFile(t, f, item.Inode, []byte(want))
				}
			}
			// Without --replace, ALL conflicts are rejected before any mutation.
			opts.To = ""
			conflict, err := f.RestoreHistory(ctx, opts)
			if !errors.Is(err, meta.ErrExists) || conflict.Completed != 0 {
				t.Fatal(conflict, err)
			}
			readHistoryFile(t, f, a.Inode(), []byte("modified-a"))
			opts.Replace = true
			restored, err := f.RestoreHistory(ctx, opts)
			if err != nil || restored.Completed != 5 {
				t.Fatal(restored, err)
			}
			restoredDir, err := f.namespace.Lookup(1, "docs")
			if err != nil || restoredDir.Inode != dir.Inode || restoredDir.Mode != 0700 || restoredDir.UID != 12 {
				t.Fatal(restoredDir, err)
			}
			// A directory ID with recursive=false also restores attributes in
			// place, including when the directory still has live children.
			if restoredDir, err := f.RestoreVersion(ctx, checkpoints[0].ID, 1, "docs", true); err != nil || restoredDir.Inode != dir.Inode {
				t.Fatal(restoredDir, err)
			}
			for _, item := range restored.Items {
				if item.Path == "/docs/a" {
					if item.Inode == a.Inode() {
						t.Fatal("file inode reused")
					}
					readHistoryFile(t, f, item.Inode, []byte("original-a"))
				}
			}
			readHistoryFile(t, f, later.Inode(), []byte("created-later"))
			readHistoryFile(t, f, renamed.Inode(), []byte("original-renamed")) // /moved remains
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Path: "/docs/a"})
			if err != nil || versions[len(versions)-1].Operation != "restore-replace" {
				t.Fatal(versions, err)
			}
			if err := f.namespace.Store().WalkHistory(ctx, nil); err != nil {
				t.Fatal(err)
			}
			var wantUsage int64
			for _, entry := range f.namespace.Snapshot().Entries {
				if entry.Kind == meta.KindFile {
					wantUsage += entry.Size
				}
			}
			if got := f.quota.UsageBytes(); got != wantUsage {
				t.Fatal("restore quota accounting", got, wantUsage)
			}
		})
	}
}

func TestHistoryTreeSpoolSurvivesSourcePruning(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true)
	dir, err := f.namespace.Create(ctx, 1, "dir", meta.KindDirectory, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var sources []meta.HistoryVersion
	for _, name := range []string{"a", "b"} {
		file, err := f.CreateFile(ctx, dir.Inode, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte("saved-"+name), 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
		v, err := f.CheckpointFile(ctx, file.Inode(), "wanted")
		if err != nil {
			t.Fatal(err)
		}
		sources = append(sources, v)
	}
	cutoff := time.Now().UTC()
	// The first target's protective preimage will prune BOTH selected sources.
	f.history.retention.MaxAge = time.Nanosecond
	temp := t.TempDir()
	result, err := f.RestoreHistory(ctx, HistoryRestoreOptions{Path: "/dir", At: cutoff, Recursive: true, Replace: true, TempDir: temp})
	if err != nil || result.Completed != 2 {
		t.Fatal(result, err)
	}
	for _, v := range sources {
		if _, err := f.namespace.Store().HistoryVersion(ctx, v.ID); !errors.Is(err, meta.ErrNotFound) {
			t.Fatal("test did not prune original source", err)
		}
	}
	for _, item := range result.Items {
		readHistoryFile(t, f, item.Inode, []byte("saved-"+filepath.Base(item.Path)))
	}
	if files, err := os.ReadDir(temp); err != nil || len(files) != 0 {
		t.Fatal("spool leaked", files, err)
	}
}

func TestHistoryTreePreflightFailureHasNoNamespaceEffects(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true)
	for _, name := range []string{"a", "b", "c"} {
		file, err := f.CreateFile(ctx, 1, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := f.CheckpointFile(ctx, file.Inode(), "empty"); err != nil {
			t.Fatal(err)
		}
	}
	for _, o := range []HistoryRestoreOptions{
		{Path: "/", To: "/copy", Recursive: true, PlanBytes: 1024},
		{Path: "/a", To: "/missing-parent/copy"},
		{Path: "/a", To: "/copy", TempDir: filepath.Join(t.TempDir(), "missing")},
		{Path: "/nothing", To: "/copy", Recursive: true},
	} {
		o.At = time.Now().UTC()
		result, err := f.RestoreHistory(ctx, o)
		if err == nil || result.Completed != 0 {
			t.Fatal(o, result, err)
		}
		if _, err := f.namespace.Lookup(1, "copy"); !errors.Is(err, meta.ErrNotFound) {
			t.Fatal("preflight mutated namespace", err)
		}
	}
}

func TestHistoryTimeSelectionUsesTimeThenID(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, false)
	file, err := f.CreateFile(ctx, 1, "file", 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	e, err := f.namespace.Get(file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	var versions []meta.HistoryVersion
	for _, delta := range []time.Duration{-3 * time.Second, -time.Second, -2 * time.Second, -time.Second, time.Second} {
		versions = append(versions, meta.HistoryVersion{Time: at.Add(delta), Operation: "checkpoint", Path: "/file", Entry: e})
	}
	saved, err := f.namespace.Store().RecordHistory(ctx, versions, f.history.retention)
	if err != nil {
		t.Fatal(err)
	}
	result, err := f.RestoreHistory(ctx, HistoryRestoreOptions{Path: "/file", At: at, To: "/copy", DryRun: true})
	if err != nil || len(result.Items) != 1 || result.Items[0].Version != saved[3].ID {
		t.Fatal(result, err)
	}
}

func TestHistoryTreeMissingObjectFailsBeforeFirstRestore(t *testing.T) {
	ctx := context.Background()
	f := newHistoryFixture(t, true)
	var last meta.HistoryVersion
	for _, name := range []string{"a", "b"} {
		file, err := f.CreateFile(ctx, 1, name, 0)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := file.WriteAt(ctx, []byte("different-content-"+name), 0); err != nil {
			t.Fatal(err)
		}
		if err := file.Close(ctx); err != nil {
			t.Fatal(err)
		}
		last, err = f.CheckpointFile(ctx, file.Inode(), "source")
		if err != nil {
			t.Fatal(err)
		}
	}
	key, err := chunk.Key(last.Entry.Chunks[0].Hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.chunks.Backend.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	temp := t.TempDir()
	result, err := f.RestoreHistory(ctx, HistoryRestoreOptions{Path: "/", To: "/copy", At: time.Now().UTC(), Recursive: true, TempDir: temp})
	if err == nil || result.Completed != 0 {
		t.Fatal(result, err)
	}
	if _, err := f.namespace.Lookup(1, "copy"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("preflight published partial tree", err)
	}
	if files, err := os.ReadDir(temp); err != nil || len(files) != 0 {
		t.Fatal("spool leaked after error", files, err)
	}
}
