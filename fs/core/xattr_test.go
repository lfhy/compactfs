package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

func TestXattrPreservesPendingDataAndSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		for _, staged := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/staging=%t", engine, staged), func(t *testing.T) {
				root := t.TempDir()
				options := meta.Options{Path: filepath.Join(root, "metadata"), Engine: engine}
				raw := ""
				if staged {
					raw = filepath.Join(root, "raw")
				}
				objects := backend.NewMemory()
				f, closeFS := openAttributesMetadataFS(t, options, objects, raw)
				file, err := f.CreateFile(ctx, 1, "file", 0)
				if err != nil {
					t.Fatal(err)
				}
				want := bytes.Repeat([]byte("pending-xattr-data"), 600)
				if _, err := file.WriteAt(ctx, want, 0); err != nil {
					t.Fatal(err)
				}
				name, value := "user.raw/\xff", []byte{0, 255, 1, 0}
				if err := f.SetXattr(ctx, file.Inode(), name, value, 1); err != nil {
					t.Fatal(err)
				}
				if err := file.Sync(ctx, true); err != nil {
					t.Fatal(err)
				}
				image, err := f.namespace.GetDataEntry(file.Inode())
				if err != nil || image.Xattrs != nil || len(image.Chunks) == 0 {
					t.Fatal("data image retained unrelated attributes", image.Xattrs, err)
				}
				originalRef := image.Chunks[0]
				image.Chunks[0].Hash = "caller-owned-manifest"
				_, ref, err := f.namespace.GetChunk(file.Inode(), 0)
				if err != nil || ref != originalRef {
					t.Fatal("data image shared a mutable manifest", ref, err)
				}
				attr, err := f.GetAttr(ctx, file.Inode())
				if err != nil || attr.Xattrs != nil {
					t.Fatalf("attribute hot path leaked xattrs: %+v %v", attr, err)
				}
				if err := file.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := closeFS(); err != nil {
					t.Fatal(err)
				}
				f, _ = openAttributesMetadataFS(t, options, objects, raw)
				got, err := f.GetXattr(ctx, file.Inode(), name)
				if err != nil || !bytes.Equal(got, value) {
					t.Fatalf("reopen xattr=%x: %v", got, err)
				}
				got[0] = 99
				got, err = f.GetXattr(ctx, file.Inode(), name)
				if err != nil || !bytes.Equal(got, value) {
					t.Fatal("caller mutated published value", got, err)
				}
				opened, err := f.OpenData(ctx, file.Inode())
				if err != nil {
					t.Fatal(err)
				}
				data := make([]byte, len(want))
				if _, err := opened.ReadAt(ctx, data, 0); err != nil || !bytes.Equal(data, want) {
					t.Fatal("xattr changed data", err)
				}
				if _, err := f.Link(ctx, file.Inode(), 1, "alias"); err != nil {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, "file", meta.UnlinkAny); err != nil {
					t.Fatal(err)
				}
				if err := f.Unlink(ctx, 1, "alias", meta.UnlinkAny); err != nil {
					t.Fatal(err)
				}
				if got, err := f.GetXattr(ctx, opened.Inode(), name); err != nil || !bytes.Equal(got, value) {
					t.Fatal("open orphan lost xattr", got, err)
				}
				if err := opened.Close(ctx); err != nil {
					t.Fatal(err)
				}
				if err := f.SyncMetadata(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err := f.GetXattr(ctx, opened.Inode(), name); !errors.Is(err, meta.ErrNotFound) {
					t.Fatal("retired inode retained xattr", err)
				}
			})
		}
	}
}

func TestUnsupportedCapabilityXattrCannotBypassSharedAccess(t *testing.T) {
	f := newHistoryFixture(t, false)
	ctx := context.Background()
	e, err := f.Create(ctx, 1, "file", meta.KindFile, 0755, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	before, err := f.GetAttr(ctx, e.Inode)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SetXattr(ctx, e.Inode, "security.capability", []byte("unsupported"), 0); !errors.Is(err, syscall.EOPNOTSUPP) {
		t.Fatal(err)
	}
	after, err := f.GetAttr(ctx, e.Inode)
	if err != nil || !after.ChangeTime.Equal(before.ChangeTime) {
		t.Fatal("unsupported set changed ctime", err)
	}
	versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: e.Inode})
	if err != nil || len(versions) != 0 {
		t.Fatal("unsupported capability retained history", versions, err)
	}
	// Even a privileged low-level metadata image must not expose executable
	// capabilities through Access before every data path implements killpriv.
	if err := f.namespace.SetXattr(ctx, e.Inode, "security.capability", []byte("opaque lower-level bytes"), 0); err != nil {
		t.Fatal(err)
	}
	if err := f.SetXattr(ctx, e.Inode, "user.visible", nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := f.GetXattr(ctx, e.Inode, "security.capability"); !errors.Is(err, syscall.ENODATA) {
		t.Fatal(err)
	}
	if got, err := f.ListXattr(ctx, e.Inode); err != nil || string(got) != "user.visible\x00" {
		t.Fatal("unsupported capability in list", got, err)
	}
	if err := f.RemoveXattr(ctx, e.Inode, "security.capability"); err != nil {
		t.Fatal("cannot clean lower-level capability", err)
	}
}

func TestXattrHistoryAndDirectoryRestore(t *testing.T) {
	for _, staged := range []bool{false, true} {
		for _, mode := range []string{"backend", "journal"} {
			if mode == "journal" && !staged {
				continue
			}
			t.Run(fmt.Sprintf("%s/staging=%t", mode, staged), func(t *testing.T) {
				ctx := context.Background()
				f := newHistoryFixture(t, staged, option.WithHistory(option.HistoryConfig{Mode: mode}))
				for _, kind := range []meta.Kind{meta.KindFile, meta.KindDirectory} {
					name := fmt.Sprintf("kind-%d", kind)
					e, err := f.Create(ctx, 1, name, kind, 0755, 0, 0)
					if err != nil {
						t.Fatal(err)
					}
					if err := f.SetXattr(ctx, e.Inode, "user.version", []byte("old"), 0); err != nil {
						t.Fatal(err)
					}
					v, err := f.CheckpointFile(ctx, e.Inode, "saved")
					if err != nil {
						t.Fatal(err)
					}
					before, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: e.Inode})
					if err != nil {
						t.Fatal(err)
					}
					if err := f.SetXattr(ctx, e.Inode, "user.version", nil, 1); !errors.Is(err, syscall.EEXIST) {
						t.Fatal(err)
					}
					if err := f.RemoveXattr(ctx, e.Inode, "user.missing"); !errors.Is(err, syscall.ENODATA) {
						t.Fatal(err)
					}
					after, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: e.Inode})
					if err != nil || len(after) != len(before) {
						t.Fatal("rejected xattr retained a history image", len(before), len(after), err)
					}
					if err := f.SetXattr(ctx, e.Inode, "user.version", []byte("new"), 2); err != nil {
						t.Fatal(err)
					}
					if err := f.SetXattr(ctx, e.Inode, "user.extra", []byte("remove on restore"), 0); err != nil {
						t.Fatal(err)
					}
					restored, err := f.RestoreVersion(ctx, v.ID, 1, name, true)
					if err != nil {
						t.Fatal(err)
					}
					if got, err := f.GetXattr(ctx, restored.Inode, "user.version"); err != nil || string(got) != "old" {
						t.Fatal("history lost xattr", got, err)
					}
					if _, err := f.GetXattr(ctx, restored.Inode, "user.extra"); !errors.Is(err, syscall.ENODATA) {
						t.Fatal("restore merged newer xattrs", err)
					}
				}
			})
		}
	}
}

func TestExternalVersionIncludesRawXattrNamesAndValues(t *testing.T) {
	e := meta.Entry{Inode: 2, Kind: meta.KindFile, Xattrs: map[string][]byte{"user.\xff": {1}}}
	a := ExternalVersion(e)
	e.Xattrs = map[string][]byte{"user.\xfe": {1}}
	if a == ExternalVersion(e) {
		t.Fatal("non-UTF8 attribute names collided")
	}
	e.Xattrs = map[string][]byte{"user.\xff": {2}}
	if a == ExternalVersion(e) {
		t.Fatal("attribute value missing from version")
	}
	e.Xattrs = map[string][]byte{"user.b": {2}, "user.a": {1}}
	a = ExternalVersion(e)
	e.Xattrs = map[string][]byte{"user.a": {1}, "user.b": {2}}
	if a != ExternalVersion(e) {
		t.Fatal("attribute map iteration changed version")
	}
}

func TestXattrActiveJournalEpochDataAndHistorySurviveReopen(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble} {
		t.Run(engine, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			root := t.TempDir()
			metadata, rawPath := filepath.Join(root, "metadata"), filepath.Join(root, "raw")
			objects, err := backend.NewLocal(filepath.Join(root, "backend"))
			if err != nil {
				t.Fatal(err)
			}
			open := func() (*FileSystem, func() error) {
				t.Helper()
				raw, err := writer.Open(rawPath, 8<<20, metadata)
				if err != nil {
					t.Fatal(err)
				}
				f, err := New(Config{Metadata: &meta.Options{Path: metadata, Engine: engine, CacheBytes: 8 << 20}, Staging: raw,
					Chunks: &chunk.Store{Backend: objects, Codec: codec.Raw{}}, ChunkSize: 1024, Workers: 2,
					History: &HistoryConfig{Mode: "journal", MaxVersions: 100}, Read: &ReadConfig{}})
				if err != nil {
					_ = raw.Close()
					t.Fatal(err)
				}
				// Keep the foreground epoch nonempty deterministically. The idle
				// checkpoint worker is stopped only for this owned test fixture;
				// public WriteAt/SetXattr/Sync and journal encoding are unchanged.
				f.history.journal.cancel()
				<-f.history.journal.done
				var once sync.Once
				var closeErr error
				closeFS := func() error { once.Do(func() { closeErr = errors.Join(f.Close(), raw.Close()) }); return closeErr }
				t.Cleanup(func() {
					if err := closeFS(); err != nil {
						t.Error(err)
					}
				})
				return f, closeFS
			}
			f, closeFS := open()
			file, err := f.CreateFile(ctx, 1, "file", 0)
			if err != nil {
				t.Fatal(err)
			}
			inode := file.Inode()
			if err := f.SetXattr(ctx, inode, "user.version", []byte("old"), 0); err != nil {
				t.Fatal(err)
			}
			first := bytes.Repeat([]byte("first-journal-image\x00"), 173)
			second := bytes.Repeat([]byte("second-journal-image\xff"), 181)
			if n, err := file.WriteAt(ctx, first, 0); err != nil || n != len(first) {
				t.Fatal(n, err)
			}
			if f.history.journal.log.Empty() || f.historyIOStats().BufferedWrites != 1 {
				t.Fatal("first write did not create a nonempty journal epoch")
			}
			if err := f.SetXattr(ctx, inode, "user.version", []byte("new"), meta.XattrReplace); err != nil {
				t.Fatal(err)
			}
			if !f.history.journal.log.Empty() || f.historyIOStats().BufferedWrites != 0 {
				t.Fatal("xattr mutation did not consume the old active epoch")
			}
			if _, active, err := f.namespace.Store().ActiveHistoryJournal(ctx); err != nil || active {
				t.Fatal("old journal base remained active after xattr", active, err)
			}
			if n, err := file.WriteAt(ctx, second, 0); err != nil || n != len(second) {
				t.Fatal(n, err)
			}
			if f.history.journal.log.Empty() || f.historyIOStats().BufferedWrites != 1 {
				t.Fatal("second write did not start a fresh epoch")
			}
			bases := 0
			if err := f.history.journal.log.Scan(ctx, func(data []byte) error {
				if len(data) == 0 || data[0] != 1 {
					return nil
				}
				base, err := decodeJournalBase(data)
				if err != nil {
					return err
				}
				bases++
				if base.Entry.Inode != inode || string(base.Entry.Xattrs["user.version"]) != "new" || base.Entry.Size != int64(len(first)) {
					return fmt.Errorf("new epoch captured stale base: inode=%d size=%d attrs=%v", base.Entry.Inode, base.Entry.Size, base.Entry.Xattrs)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if bases != 1 {
				t.Fatal("unexpected fresh journal base count", bases)
			}
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := closeFS(); err != nil {
				t.Fatal(err)
			}
			f, _ = open()
			readHistoryFile(t, f, inode, second)
			if value, err := f.GetXattr(ctx, inode, "user.version"); err != nil || string(value) != "new" {
				t.Fatal("reopen restored stale xattr base", string(value), err)
			}
			versions, err := f.HistoryVersions(ctx, meta.HistoryQuery{Inode: inode, Limit: 100})
			if err != nil || len(versions) != 4 {
				t.Fatal("history count/order", len(versions), err)
			}
			operations := []string{"setxattr", "write", "setxattr", "write"}
			values := []string{"", "old", "old", "new"}
			images := [][]byte{nil, nil, first, first}
			for i, version := range versions {
				if version.Operation != operations[i] || string(version.Entry.Xattrs["user.version"]) != values[i] || (i > 0 && version.ID <= versions[i-1].ID) {
					t.Fatalf("version %d lost history order/attributes: %+v", i, version)
				}
				restored, err := f.RestoreVersion(ctx, version.ID, 1, fmt.Sprintf("history-%d", i), false)
				if err != nil {
					t.Fatal(i, err)
				}
				if restored.Size != int64(len(images[i])) {
					t.Fatal("restored history size", i, restored.Size)
				}
				if len(images[i]) != 0 {
					readHistoryFile(t, f, restored.Inode, images[i])
				}
				value, err := f.GetXattr(ctx, restored.Inode, "user.version")
				if values[i] == "" {
					if !errors.Is(err, syscall.ENODATA) {
						t.Fatal("first preimage unexpectedly had xattr", err)
					}
				} else if err != nil || string(value) != values[i] {
					t.Fatal("restored history attribute", i, string(value), err)
				}
			}
			// Restoring an older base under a new name must not overwrite the
			// live source inode's newer attribute or complete current data.
			readHistoryFile(t, f, inode, second)
			if value, err := f.GetXattr(ctx, inode, "user.version"); err != nil || string(value) != "new" {
				t.Fatal("old history base overwrote live xattr", string(value), err)
			}
		})
	}
}
