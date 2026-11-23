package files

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

// The wrapper preserves the real core/Local implementation. It can make the
// observed version stale after the server's preflight and immediately before
// the real CAS, proving that preflight alone is not treated as the commit.
type sameInodeObservedAccess struct {
	core.Access
	storage *core.FileSystem
	inode   atomic.Uint64
	inject  atomic.Bool
	changes atomic.Uint32
	cas     atomic.Int32
	pathCAS atomic.Int32
}

func (a *sameInodeObservedAccess) EntryVersion(ctx context.Context, parent uint64, name string) (meta.EntryVersion, error) {
	return a.storage.EntryVersion(ctx, parent, name)
}

func (a *sameInodeObservedAccess) beforeCAS(ctx context.Context) error {
	if a.inject.Swap(false) {
		value := fmt.Sprintf("changed-%d", a.changes.Add(1))
		return a.storage.SetXattr(ctx, a.inode.Load(), "user.rename-test-race", []byte(value), 0)
	}
	return nil
}

func (a *sameInodeObservedAccess) RenameEntryCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion) error {
	a.cas.Add(1)
	if err := a.beforeCAS(ctx); err != nil {
		return err
	}
	return a.storage.RenameEntryCAS(ctx, parent, name, newParent, newName, source, destination)
}

func (a *sameInodeObservedAccess) RenameEntryPathCAS(ctx context.Context, parent uint64, name string, newParent uint64, newName string, source, destination meta.EntryVersion, ancestry []meta.DentryVersion) error {
	a.pathCAS.Add(1)
	if err := a.beforeCAS(ctx); err != nil {
		return err
	}
	return a.storage.RenameEntryPathCAS(ctx, parent, name, newParent, newName, source, destination, ancestry)
}

func (a *sameInodeObservedAccess) UnlinkEntryCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion) error {
	return a.storage.UnlinkEntryCAS(ctx, parent, name, kind, expected)
}

func (a *sameInodeObservedAccess) UnlinkEntryPathCAS(ctx context.Context, parent uint64, name string, kind meta.UnlinkKind, expected meta.EntryVersion, ancestry []meta.DentryVersion) error {
	return a.storage.UnlinkEntryPathCAS(ctx, parent, name, kind, expected, ancestry)
}

type sameInodeSyncFile struct {
	core.DataFile
	failSync atomic.Bool
	syncs    atomic.Int32
	closes   atomic.Int32
}

func (f *sameInodeSyncFile) Sync(ctx context.Context, backend bool) error {
	f.syncs.Add(1)
	if f.failSync.Load() {
		return syscall.EIO
	}
	return f.DataFile.Sync(ctx, backend)
}

func (f *sameInodeSyncFile) CloseLocal(ctx context.Context) error {
	f.closes.Add(1)
	return f.DataFile.CloseLocal(ctx)
}

func differentSameInodeVersion(v meta.EntryVersion) meta.EntryVersion {
	first := byte('0')
	if v.Digest[0] == first {
		first = '1'
	}
	v.Digest = string(first) + v.Digest[1:]
	return v
}

// The entire fixture runs in its own child test process. A regression in the
// server's non-cancelable mutex wait cannot leave the package test process
// blocked; the parent kills and waits for precisely this child on timeout.
func TestRemoteConditionalSameInodeNoDeadlock(t *testing.T) {
	const childEnv = "CPFS_TEST_SAME_INODE_RENAME_CHILD"
	if os.Getenv(childEnv) != "1" {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRemoteConditionalSameInodeNoDeadlock$", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), childEnv+"=1", "TMPDIR="+t.TempDir())
		output, err := cmd.CombinedOutput()
		if ctx.Err() != nil {
			t.Fatalf("same-inode child did not complete and was terminated: %v", ctx.Err())
		}
		if err != nil {
			t.Fatalf("same-inode child: %v\n%s", err, output)
		}
		return
	}

	for _, staged := range []bool{false, true} {
		for _, alias := range []bool{false, true} {
			t.Run(fmt.Sprintf("staging=%t/alias=%t", staged, alias), func(t *testing.T) {
				testRemoteConditionalSameInode(t, staged, alias)
			})
		}
	}
}

func testRemoteConditionalSameInode(t *testing.T, staged, alias bool) {
	t.Helper()
	root := t.TempDir()
	fixture := newIntegrationFixture(t, root, staged, 4096)
	observed := &sameInodeObservedAccess{Access: fixture.storage, storage: fixture.storage}
	fixture.server.mu.Lock()
	fixture.server.cfg.FileSystem = observed
	fixture.server.mu.Unlock()
	client := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	payload := []byte("same inode retains its data")
	entry := createRemoteVersionFile(t, ctx, client, "source", payload)
	target := "source"
	if alias {
		if _, err := client.Link(ctx, entry.Inode, 1, "alias"); err != nil {
			t.Fatal(err)
		}
		target = "alias"
	}
	local, err := fixture.storage.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	wrapped := &sameInodeSyncFile{DataFile: local}
	t.Cleanup(func() { wrapped.failSync.Store(false) })
	shared := &sharedFile{file: wrapped}
	fixture.server.mu.Lock()
	if fixture.server.files[entry.Inode] != nil {
		fixture.server.mu.Unlock()
		t.Fatal("test expected no existing server file owner")
	}
	fixture.server.files[entry.Inode] = shared
	fixture.server.mu.Unlock()
	observed.inode.Store(entry.Inode)

	versions := func() (meta.EntryVersion, meta.EntryVersion) {
		t.Helper()
		source, err := client.EntryVersion(ctx, 1, "source")
		if err != nil {
			t.Fatal(err)
		}
		destination, err := client.EntryVersion(ctx, 1, target)
		if err != nil {
			t.Fatal(err)
		}
		return source, destination
	}
	checkRetained := func() {
		t.Helper()
		fixture.server.mu.Lock()
		retained := fixture.server.files[entry.Inode] == shared && shared.refs == 0
		fixture.server.mu.Unlock()
		if !retained || wrapped.closes.Load() != 0 {
			t.Fatalf("same-inode rename dropped owner: retained=%t CloseLocal=%d", retained, wrapped.closes.Load())
		}
		wantLinks := uint32(1)
		if alias {
			wantLinks = 2
		}
		for _, name := range []string{"source", target} {
			got, err := client.Lookup(ctx, 1, name)
			if err != nil || got.Inode != entry.Inode || got.Nlink != wantLinks {
				t.Fatalf("same-inode operation changed %q: %+v err=%v", name, got, err)
			}
		}
	}

	source, destination := versions()
	requireVersionConflict(t, client.RenameEntryCAS(ctx, 1, "source", 1, target, differentSameInodeVersion(source), destination))
	requireVersionConflict(t, client.RenameEntryCAS(ctx, 1, "source", 1, target, source, differentSameInodeVersion(destination)))
	requireVersionConflict(t, client.RenameEntryPathCAS(ctx, 1, "source", 1, target, differentSameInodeVersion(source), destination, nil))
	requireVersionConflict(t, client.RenameEntryPathCAS(ctx, 1, "source", 1, target, source, differentSameInodeVersion(destination), nil))
	if observed.cas.Load() != 0 || observed.pathCAS.Load() != 0 || wrapped.syncs.Load() != 0 {
		t.Fatal("stale preflight reached Sync or namespace CAS")
	}

	// NoReplace refuses the existing name even for aliases. Conditional
	// Exchange remains invalid; ordinary same-inode Exchange is a no-op.
	q := request{Parent: 1, Name: "source", NewParent: 1, NewName: target, SourceExpected: &source, Expected: &destination}
	q.RenameFlags = meta.RenameNoReplace
	if _, err := client.call(ctx, "rename_entry", q); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("conditional NoReplace existing destination: %v", err)
	}
	q.RenameFlags = meta.RenameExchange
	if _, err := client.call(ctx, "rename_entry", q); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("conditional Exchange must be invalid: %v", err)
	}
	if err := client.RenameEntryFlags(ctx, 1, "source", 1, target, meta.RenameNoReplace); !errors.Is(err, meta.ErrExists) {
		t.Fatalf("NoReplace existing destination: %v", err)
	}
	if err := client.RenameEntryFlags(ctx, 1, "source", 1, target, meta.RenameExchange); err != nil {
		t.Fatalf("same-inode Exchange: %v", err)
	}
	checkRetained()

	// The same-inode case must still be fenced by the source lease check.
	// This local lease is an injected server state, not distributed fencing.
	fixture.server.mu.Lock()
	fixture.server.leases["same-inode-test-lease"] = &writeLease{file: shared, plan: directPlan{Expires: time.Now().Add(time.Minute)}}
	fixture.server.mu.Unlock()
	removeLease := func() {
		fixture.server.mu.Lock()
		delete(fixture.server.leases, "same-inode-test-lease")
		fixture.server.mu.Unlock()
	}
	t.Cleanup(removeLease)
	if err := client.RenameEntryCAS(ctx, 1, "source", 1, target, source, destination); !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("same-inode CAS with active writer lease: %v", err)
	}
	removeLease()
	if observed.cas.Load() != 0 || wrapped.syncs.Load() != 0 {
		t.Fatal("active lease reached Sync or namespace CAS")
	}
	checkRetained()

	// A Sync error is returned without publication or losing the cached file;
	// the next request using the same versions can retry successfully.
	wrapped.failSync.Store(true)
	if err := client.RenameEntryCAS(ctx, 1, "source", 1, target, source, destination); !errors.Is(err, syscall.EIO) {
		t.Fatalf("injected Sync failure: %v", err)
	}
	if observed.cas.Load() != 0 {
		t.Fatal("failed Sync reached namespace CAS")
	}
	checkRetained()
	wrapped.failSync.Store(false)
	if err := client.RenameEntryCAS(ctx, 1, "source", 1, target, source, destination); err != nil {
		t.Fatalf("same-inode CAS retry: %v", err)
	}
	if observed.cas.Load() != 1 {
		t.Fatalf("real namespace CAS calls=%d, want=1", observed.cas.Load())
	}
	checkRetained()

	// Simulate a different metadata writer at the exact preflight/commit
	// boundary. The real CAS must reject the token and a refreshed retry works.
	for _, guarded := range []bool{false, true} {
		source, destination = versions()
		observed.inject.Store(true)
		callCAS := func(s, d meta.EntryVersion) error {
			if guarded {
				return client.RenameEntryPathCAS(ctx, 1, "source", 1, target, s, d, nil)
			}
			return client.RenameEntryCAS(ctx, 1, "source", 1, target, s, d)
		}
		requireVersionConflict(t, callCAS(source, destination))
		checkRetained()
		source, destination = versions()
		if err := callCAS(source, destination); err != nil {
			t.Fatalf("guarded=%t refreshed CAS retry: %v", guarded, err)
		}
		checkRetained()
	}
	if observed.cas.Load() != 3 || observed.pathCAS.Load() != 2 {
		t.Fatalf("final CAS not reached: plain=%d guarded=%d", observed.cas.Load(), observed.pathCAS.Load())
	}

	fixture.close()
	reopened := newIntegrationFixture(t, root, staged, 4096)
	reader := reopened.dial("writer", nil)
	for _, name := range []string{"source", target} {
		if got := readRemoteVersionFile(t, ctx, reader, name, len(payload)); string(got) != string(payload) {
			t.Fatalf("reopened %q content: %q", name, got)
		}
	}
	reopened.close()
}
