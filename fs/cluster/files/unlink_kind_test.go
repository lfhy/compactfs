package files

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"syscall"
	"testing"

	"github.com/lfhy/compactfs/fs/meta"
)

func TestRemoteTypedUnlinkRejectsBeforeCloseLocal(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 4096)
	client := f.dial("writer", nil)
	ctx := context.Background()
	entry, err := client.Create(ctx, 1, "retained", meta.KindFile, 0o600, 17, 18)
	if err != nil {
		t.Fatal(err)
	}
	local, err := f.storage.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &failingCloseFile{DataFile: local}
	wrapped.fail.Store(true)
	shared := &sharedFile{file: wrapped}
	f.server.mu.Lock()
	f.server.files[entry.Inode] = shared
	f.server.mu.Unlock()
	// Let fixture shutdown release the retained local owner even on assertion
	// failure. No rejected request may drop this server-side zero-ref file.
	t.Cleanup(func() { wrapped.fail.Store(false) })
	parent, err := f.storage.GetAttr(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	initial, err := f.storage.Lookup(ctx, 1, "retained")
	if err != nil {
		t.Fatal(err)
	}
	checkUnchanged := func(wantCalls int32) {
		t.Helper()
		got, err := f.storage.Lookup(ctx, 1, "retained")
		if err != nil || !reflect.DeepEqual(got, initial) {
			t.Fatalf("rejection changed inode/name: %+v %v", got, err)
		}
		gotParent, err := f.storage.GetAttr(ctx, 1)
		if err != nil || !reflect.DeepEqual(gotParent, parent) {
			t.Fatalf("rejection changed parent: %+v %v", gotParent, err)
		}
		f.server.mu.Lock()
		retained := f.server.files[entry.Inode] == shared && shared.refs == 0
		f.server.mu.Unlock()
		if !retained || wrapped.calls.Load() != wantCalls {
			t.Fatalf("rejection changed close ownership: retained=%v calls=%d want=%d", retained, wrapped.calls.Load(), wantCalls)
		}
	}
	if err := client.Unlink(ctx, 1, "retained", meta.UnlinkKind(255)); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("invalid local policy: %v", err)
	}
	checkUnchanged(0)
	// A signed peer can bypass the client preflight; the server must reject
	// unknown selectors before Lookup/CloseLocal or a namespace mutation.
	if _, err := client.call(ctx, "unlink", request{Parent: 1, Name: "retained", UnlinkKind: meta.UnlinkKind(255)}); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("invalid wire policy: %v", err)
	}
	checkUnchanged(0)
	if err := client.Unlink(ctx, 1, "retained", meta.UnlinkDirectory); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("rmdir regular file: %v", err)
	}
	checkUnchanged(0)
	if err := client.Unlink(ctx, 1, "retained", meta.UnlinkNonDirectory); !errors.Is(err, syscall.EIO) {
		t.Fatalf("injected CloseLocal rejection: %v", err)
	}
	checkUnchanged(1)
	wrapped.fail.Store(false)
	if err := client.Unlink(ctx, 1, "retained", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	if wrapped.calls.Load() != 2 {
		t.Fatalf("successful retry close count=%d", wrapped.calls.Load())
	}
	if _, err := client.Lookup(ctx, 1, "retained"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("successful retry retained name: %v", err)
	}
	f.server.mu.Lock()
	remaining := len(f.server.files) + len(f.server.handles)
	f.server.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("successful retry retained %d owners", remaining)
	}
}

func TestRemoteTypedUnlinkKeepsOpenOrphan(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 4096)
	client, peer := f.dial("writer", nil), f.dial("writer", nil)
	ctx := context.Background()
	file, err := client.CreateData(ctx, 1, "open", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := file.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	want := []byte("still owned by an open remote descriptor")
	if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
		t.Fatal(n, err)
	}
	if err := peer.Unlink(ctx, 1, "open", meta.UnlinkDirectory); !errors.Is(err, syscall.ENOTDIR) {
		t.Fatalf("wrong-type open unlink: %v", err)
	}
	if e, err := peer.Lookup(ctx, 1, "open"); err != nil || e.Inode != file.Inode() || e.Nlink != 1 {
		t.Fatal("rejected rmdir changed open file", e, err)
	}
	if err := peer.Unlink(ctx, 1, "open", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Lookup(ctx, 1, "open"); !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
	if e, err := file.Stat(ctx); err != nil || e.Nlink != 0 || e.Size != int64(len(want)) {
		t.Fatal("open orphan stat", e, err)
	}
	if n, err := file.WriteAt(ctx, []byte("FD"), 0); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	copy(want, "FD")
	got := make([]byte, len(want))
	if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("open orphan content: n=%d err=%v got=%q", n, err, got)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.storage.GetAttr(ctx, file.Inode()); !errors.Is(err, meta.ErrNotFound) {
		t.Fatalf("final remote close retained orphan: %v", err)
	}
}

func TestRemoteTypedUnlinkChecksKindBeforeDirectLease(t *testing.T) {
	f := newDirectFixture(t, false, "raw")
	ctx := context.Background()
	file, err := f.client.CreateData(ctx, 1, "leased", 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close(context.Background()) })
	if _, err := file.(*File).call(ctx, "direct.begin", request{Offset: 0, Size: 4}); err != nil {
		t.Fatal(err)
	}
	before, err := f.core.GetAttr(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		kind meta.UnlinkKind
		want syscall.Errno
	}{{meta.UnlinkKind(255), syscall.EINVAL}, {meta.UnlinkDirectory, syscall.ENOTDIR}, {meta.UnlinkNonDirectory, syscall.EAGAIN}, {meta.UnlinkAny, syscall.EAGAIN}} {
		if _, err := f.peer.call(ctx, "unlink", request{Parent: 1, Name: "leased", UnlinkKind: row.kind}); !errors.Is(err, row.want) {
			t.Fatalf("policy=%v: got=%v want=%v", row.kind, err, row.want)
		}
		if e, err := f.core.Lookup(ctx, 1, "leased"); err != nil || !reflect.DeepEqual(e, before) {
			t.Fatal("rejected unlink changed leased inode", e, err)
		}
		f.server.mu.Lock()
		retained := len(f.server.leases) == 1 && len(f.server.handles) == 1 && f.server.files[file.Inode()] != nil
		f.server.mu.Unlock()
		if !retained {
			t.Fatal("rejected unlink revoked direct lease/handle")
		}
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.peer.Unlink(ctx, 1, "leased", meta.UnlinkNonDirectory); err != nil {
		t.Fatalf("unlink after lease release: %v", err)
	}
}

func TestRemoteTypedUnlinkUsesAuthenticatedNamespace(t *testing.T) {
	f := newNamespaceFixture(t)
	a, b, reader := f.dial(t, "a1", "scope-a"), f.dial(t, "b", "scope-b"), f.dial(t, "ar", "scope-a")
	ctx := context.Background()
	ea, err := a.Create(ctx, 1, "collision", meta.KindFile, 0o600, 17, 18)
	if err != nil {
		t.Fatal(err)
	}
	eb, err := b.Create(ctx, 1, "collision", meta.KindDirectory, 0o700, 27, 28)
	if err != nil || ea.Inode != eb.Inode {
		t.Fatal("fixture requires colliding inode IDs", ea, eb, err)
	}
	requirePermissionDenied(t, reader.Unlink(ctx, 1, "collision", meta.UnlinkNonDirectory))
	// Even a valid signed writer request cannot choose its service namespace
	// by adding a field. A is a file; B's colliding inode is an empty directory.
	var response reply
	if err := a.rpc.Call(ctx, "unlink", map[string]any{"session": a.session, "parent": 1, "name": "collision", "unlink_kind": meta.UnlinkDirectory, "namespace_id": "scope-b"}, &response); err != nil || !errors.Is(response.err(), syscall.ENOTDIR) {
		t.Fatalf("untrusted namespace selected B: reply=%+v err=%v", response, err)
	}
	if err := b.Unlink(ctx, 1, "collision", meta.UnlinkNonDirectory); !errors.Is(err, syscall.EISDIR) {
		t.Fatal(err)
	}
	if err := a.Unlink(ctx, 1, "collision", meta.UnlinkNonDirectory); err != nil {
		t.Fatal(err)
	}
	if e, err := b.Lookup(ctx, 1, "collision"); err != nil || e.Inode != eb.Inode || e.Kind != meta.KindDirectory || e.UID != 27 {
		t.Fatal("A delete changed B", e, err)
	}
	if err := b.Unlink(ctx, 1, "collision", meta.UnlinkAny); err != nil {
		t.Fatalf("untyped compatibility policy rejected empty directory: %v", err)
	}
	for _, c := range []*Client{a, b} {
		if _, err := c.GetAttr(ctx, ea.Inode); !errors.Is(err, syscall.ENOENT) {
			t.Fatalf("deleted scoped inode retained: %v", err)
		}
	}
}
