package fuse

import (
	"context"
	"errors"
	"path/filepath"
	"syscall"
	"testing"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// Use the actual upstream bridge: Node callbacks return authoritative results,
// while the bridge owns child links, file handles and lookup reference counts.
func TestRawMutationChildReferences(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, operation := range []string{"create", "mkdir", "mknod", "symlink"} {
			t.Run(engine+"/"+operation, func(t *testing.T) {
				root, raw := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
				header := gofuse.InHeader{NodeId: 1}
				var created gofuse.EntryOut
				var status gofuse.Status
				switch operation {
				case "create":
					var out gofuse.CreateOut
					status = raw.Create(nil, &gofuse.CreateIn{InHeader: header, Flags: syscall.O_CREAT | syscall.O_EXCL | syscall.O_RDWR, Mode: 0o640}, "name", &out)
					created = out.EntryOut
					if status.Ok() {
						raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: out.NodeId}, Fh: out.Fh})
					}
				case "mkdir":
					status = raw.Mkdir(nil, &gofuse.MkdirIn{InHeader: header, Mode: 0o750}, "name", &created)
				case "mknod":
					status = raw.Mknod(nil, &gofuse.MknodIn{InHeader: header, Mode: syscall.S_IFIFO | 0o640}, "name", &created)
				case "symlink":
					status = raw.Symlink(nil, &header, "target", "name", &created)
				}
				if !status.Ok() {
					t.Fatal(status)
				}
				adapter := root.GetChild("name")
				if adapter == nil || created.NodeId == 0 || adapter.StableAttr().Ino != created.Ino {
					t.Fatal("successful mutation did not register its stable inode", created)
				}
				var looked gofuse.EntryOut
				if status := raw.Lookup(nil, &header, "name", &looked); !status.Ok() || looked.NodeId != created.NodeId || looked.Ino != created.Ino {
					t.Fatalf("lookup did not reuse registered identity: %+v %v", looked, status)
				}
				raw.Forget(looked.NodeId, 1)
				if root.GetChild("name") != adapter {
					t.Fatal("lookup FORGET consumed the mutation's reference")
				}
				raw.Forget(created.NodeId, 1)
				if root.GetChild("name") != nil {
					t.Fatal("final FORGET retained an unreferenced child")
				}
				if status := raw.Lookup(nil, &header, "name", &looked); !status.Ok() || looked.Ino != created.Ino {
					t.Fatalf("reconstructed lookup lost stored inode: %+v %v", looked, status)
				}
				if operation == "mkdir" {
					status = raw.Rmdir(nil, &header, "name")
				} else {
					status = raw.Unlink(nil, &header, "name")
				}
				if !status.Ok() || root.GetChild("name") != nil {
					t.Fatal("bridge did not remove successful mutation's child", status)
				}
				raw.Forget(looked.NodeId, 1)
				if _, err := root.FS.Lookup(t.Context(), 1, "name"); !errors.Is(err, meta.ErrNotFound) {
					t.Fatal("removed name survived", err)
				}
			})
		}
	}
}

func TestRawCreateFailureDoesNotRegisterChild(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			root, raw := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			storage := fixtureStorage(root)
			root.FS = &createCompletionAccess{Access: storage, cancel: func() {}, openError: syscall.EIO}
			header := gofuse.InHeader{NodeId: 1}
			var out gofuse.CreateOut
			status := raw.Create(nil, &gofuse.CreateIn{InHeader: header, Flags: syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}, "accepted", &out)
			if status != gofuse.EIO || out.Fh != 0 || root.GetChild("accepted") != nil {
				t.Fatalf("failed reply installed child or handle: status=%v out=%+v", status, out)
			}
			// The data-open failure does not undo the accepted namespace mutation.
			stored, err := storage.Lookup(t.Context(), 1, "accepted")
			if err != nil {
				t.Fatal(err)
			}
			var looked gofuse.EntryOut
			if status := raw.Lookup(nil, &header, "accepted", &looked); !status.Ok() || looked.Ino != stored.Inode {
				t.Fatalf("lookup after accepted create failure: %+v %v", looked, status)
			}
			raw.Forget(looked.NodeId, 1)
			if root.GetChild("accepted") != nil {
				t.Fatal("failed create left a hidden lookup reference")
			}
			cancel := make(chan struct{})
			close(cancel)
			if status := raw.Create(cancel, &gofuse.CreateIn{InHeader: header, Mode: 0o600}, "cancelled", &out); status != gofuse.EINTR || root.GetChild("cancelled") != nil {
				t.Fatal("cancelled mutation installed a child", status)
			}
			if _, err := storage.Lookup(t.Context(), 1, "cancelled"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatal("cancelled mutation published a name", err)
			}
		})
	}
}

func TestRawUnlinkRecreateKeepsOpenInode(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(engine, func(t *testing.T) {
			root, raw := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
			header := gofuse.InHeader{NodeId: 1}
			var opened gofuse.CreateOut
			if status := raw.Create(nil, &gofuse.CreateIn{InHeader: header, Flags: syscall.O_RDWR | syscall.O_CREAT | syscall.O_EXCL, Mode: 0o600}, "name", &opened); !status.Ok() {
				t.Fatal(status)
			}
			released := false
			t.Cleanup(func() {
				if !released {
					raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: opened.NodeId}, Fh: opened.Fh})
				}
			})
			var alias gofuse.EntryOut
			if status := raw.Link(nil, &gofuse.LinkIn{InHeader: header, Oldnodeid: opened.NodeId}, "alias", &alias); !status.Ok() || alias.Ino != opened.Ino {
				t.Fatal("link", status, alias)
			}
			for _, name := range []string{"name", "alias"} {
				if status := raw.Unlink(nil, &header, name); !status.Ok() || root.GetChild(name) != nil {
					t.Fatal("unlink retained a dentry", name, status)
				}
			}
			var orphan gofuse.AttrOut
			if status := raw.GetAttr(nil, &gofuse.GetAttrIn{InHeader: gofuse.InHeader{NodeId: opened.NodeId}}, &orphan); !status.Ok() || orphan.Ino != opened.Ino || orphan.Nlink != 0 {
				t.Fatal("open inode lost across last unlink", status, orphan)
			}
			var replacement gofuse.EntryOut
			if status := raw.Mknod(nil, &gofuse.MknodIn{InHeader: header, Mode: syscall.S_IFIFO | 0o640}, "name", &replacement); !status.Ok() || replacement.Ino == opened.Ino || root.GetChild("name").StableAttr().Ino != replacement.Ino {
				t.Fatal("name reuse retained old adapter", status, replacement)
			}
			raw.Release(nil, &gofuse.ReleaseIn{InHeader: gofuse.InHeader{NodeId: opened.NodeId}, Fh: opened.Fh})
			released = true
			if err := root.FS.SyncMetadata(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := root.FS.GetAttr(t.Context(), opened.Ino); !errors.Is(err, meta.ErrNotFound) {
				t.Fatal("last owner did not release orphan", err)
			}
			if got := root.GetChild("name"); got == nil || got.StableAttr().Ino != replacement.Ino {
				t.Fatal("old owner release removed replacement")
			}
			raw.Forget(opened.NodeId, 2) // Create and Link each produced one reference.
			raw.Forget(replacement.NodeId, 1)
			if root.GetChild("name") != nil {
				t.Fatal("replacement was not released by its own FORGET")
			}
		})
	}
}
