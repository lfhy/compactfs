package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteHardLinksShareDataAndEnforceMutationRoles(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "staged"}[staged], func(t *testing.T) {
			f := newIntegrationFixture(t, t.TempDir(), staged, 1024)
			writer, peer, reader := f.dial("writer", nil), f.dial("writer", nil), f.dial("reader", nil)
			ctx := context.Background()
			file, err := writer.CreateData(ctx, 1, "source", 0)
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("linked data"), 500)
			if _, err := file.WriteAt(ctx, payload, 0); err != nil {
				t.Fatal(err)
			}
			alias, err := writer.Link(ctx, file.Inode(), 1, "alias")
			if err != nil || alias.Inode != file.Inode() || alias.Nlink != 2 {
				t.Fatalf("link: %+v, %v", alias, err)
			}
			_, err = reader.Link(ctx, alias.Inode, 1, "forbidden")
			requirePermissionDenied(t, err)
			requirePermissionDenied(t, reader.Unlink(ctx, 1, "alias", meta.UnlinkAny))
			requirePermissionDenied(t, reader.RenameEntry(ctx, 1, "alias", 1, "forbidden"))
			other, err := peer.OpenData(ctx, alias.Inode)
			if err != nil {
				t.Fatal(err)
			}
			read := func(h core.DataFile, want []byte) {
				t.Helper()
				got := make([]byte, len(want))
				if n, err := h.ReadAt(ctx, got, 0); err != nil && !errors.Is(err, io.EOF) || n != len(want) || !bytes.Equal(got, want) {
					t.Fatalf("shared data: n=%d error=%v equal=%v", n, err, bytes.Equal(got, want))
				}
			}
			read(other, payload)
			if err := writer.Unlink(ctx, 1, "source", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
			if _, err := other.WriteAt(ctx, []byte("ALIAS"), 0); err != nil {
				t.Fatal(err)
			}
			copy(payload, "ALIAS")
			read(file, payload)
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := peer.Lookup(ctx, 1, "source"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("removed source was resurrected: %v", err)
			}
			dir, err := writer.Create(ctx, 1, "dir", meta.KindDirectory, 0o700, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := writer.RenameEntry(ctx, 1, "alias", dir.Inode, "renamed"); err != nil {
				t.Fatal(err)
			}
			entry, err := peer.Lookup(ctx, dir.Inode, "renamed")
			if err != nil || entry.Inode != alias.Inode || entry.Nlink != 1 || entry.Parent != dir.Inode || entry.Name != "renamed" {
				t.Fatalf("renamed alias: %+v, %v", entry, err)
			}
			if err := writer.Unlink(ctx, dir.Inode, "renamed", meta.UnlinkAny); err != nil {
				t.Fatalf("detach open last link: %v", err)
			}
			if info, err := other.Stat(ctx); err != nil || info.Nlink != 0 {
				t.Fatalf("unlinked remote descriptor: %+v %v", info, err)
			}
			read(other, payload)
			if err := other.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := writer.GetAttr(ctx, alias.Inode); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("closed remote orphan retained metadata: %v", err)
			}
			// Remote special inode creation also retains its kind through RPC.
			socket, err := writer.Create(ctx, 1, "socket", meta.KindSocket, 0o600, 0, 0)
			if err != nil || socket.Kind != meta.KindSocket {
				t.Fatalf("socket metadata: %+v, %v", socket, err)
			}
			if _, err := reader.OpenData(ctx, socket.Inode); !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("socket data handle: %v", err)
			}
			if err := writer.Unlink(ctx, 1, "socket", meta.UnlinkAny); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRemoteRenameOverOneLinkKeepsOtherLinksAndHandles(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 1024)
	client := f.dial("writer", nil)
	ctx := context.Background()
	target, err := client.CreateData(ctx, 1, "target", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := target.WriteAt(ctx, []byte("retained"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Link(ctx, target.Inode(), 1, "keep"); err != nil {
		t.Fatal(err)
	}
	source, err := client.Create(ctx, 1, "replacement", meta.KindFile, 0o600, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.RenameEntry(ctx, 1, "replacement", 1, "target"); err != nil {
		t.Fatal(err)
	}
	keep, err := client.Lookup(ctx, 1, "keep")
	if err != nil || keep.Inode != target.Inode() || keep.Nlink != 1 {
		t.Fatalf("remaining target link: %+v, %v", keep, err)
	}
	got := make([]byte, len("retained"))
	if _, err := target.ReadAt(ctx, got, 0); err != nil || string(got) != "retained" {
		t.Fatalf("open target lost data: %q, %v", got, err)
	}
	if err := target.Close(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := client.Lookup(ctx, 1, "target")
	if err != nil || current.Inode != source.Inode {
		t.Fatalf("replacement target: %+v, %v", current, err)
	}
}
