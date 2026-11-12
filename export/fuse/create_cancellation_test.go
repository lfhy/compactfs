package fuse

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/option"
)

// Cancel only after the real namespace has accepted and published Create.
// This targets the exact gap before Node.Create obtains the first DataFile.
// No FUSE mount, sleeps or fake inode state are needed.
type createCompletionAccess struct {
	core.Access
	cancel           context.CancelFunc
	remote           bool
	openError        error
	created          meta.Entry
	openCalls        int
	openContextError error
	openCaller       *gofuse.Caller
	openDeadline     time.Time
	openHasDeadline  bool
}

func (a *createCompletionAccess) IsRemote() bool { return a.remote }
func (a *createCompletionAccess) Create(ctx context.Context, parent uint64, name string, kind meta.Kind, mode, uid, gid uint32) (meta.Entry, error) {
	entry, err := a.Access.Create(ctx, parent, name, kind, mode, uid, gid)
	if err == nil {
		a.created = entry
		a.cancel()
	}
	return entry, err
}
func (a *createCompletionAccess) OpenData(ctx context.Context, inode uint64) (core.DataFile, error) {
	a.openCalls++
	a.openContextError = ctx.Err()
	a.openCaller, _ = gofuse.FromContext(ctx)
	a.openDeadline, a.openHasDeadline = ctx.Deadline()
	if a.openError != nil {
		return nil, a.openError
	}
	return a.Access.OpenData(ctx, inode)
}

func TestCreateCompletesOpenAfterCommitCancellation(t *testing.T) {
	for _, engine := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		for _, remote := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/remote=%t", engine, remote), func(t *testing.T) {
				root, _ := metadataFixture(t, option.WithMetadata(meta.Options{Path: filepath.Join(t.TempDir(), "metadata"), Engine: engine, CacheBytes: 8 << 20}))
				storage := fixtureStorage(root)
				caller := &gofuse.Caller{Owner: gofuse.Owner{Uid: 123, Gid: 456}, Pid: 789}
				ctx, cancel := context.WithTimeout(gofuse.NewContext(context.Background(), caller), time.Hour)
				defer cancel()
				access := &createCompletionAccess{Access: storage, cancel: cancel, remote: remote}
				root.FS = access
				started := time.Now()
				child, handle, _, status := root.Create(ctx, "committed", syscall.O_EXCL|syscall.O_CREAT, 0644, &gofuse.EntryOut{})
				entry, lookupError := storage.Namespace().LookupAttr(1, "committed")
				if status != 0 {
					t.Fatalf("Create returned %v after namespace publication; inode=%d lookup_error=%v original_context=%v", status, entry.Inode, lookupError, ctx.Err())
				}
				if handle != nil {
					t.Cleanup(func() {
						if status := handle.(*Handle).Release(context.Background()); status != 0 {
							t.Error(status)
						}
					})
				}
				if child == nil || handle == nil || lookupError != nil || entry.Inode != access.created.Inode || entry.UID != caller.Uid || entry.GID != caller.Gid {
					t.Fatal("completion lost inode or caller identity", entry, lookupError)
				}
				if !errors.Is(ctx.Err(), context.Canceled) || access.openCalls != 1 || access.openContextError != nil || access.openCaller == nil || *access.openCaller != *caller {
					t.Fatalf("completion did not detach cancellation while retaining caller: %+v ctx=%v", access, ctx.Err())
				}
				if remote {
					if !access.openHasDeadline || access.openDeadline.Before(started.Add(29*time.Second)) || access.openDeadline.After(time.Now().Add(30*time.Second)) {
						t.Fatal("remote completion needs its own bounded 30-second deadline", access.openDeadline)
					}
				} else if access.openHasDeadline {
					t.Fatal("local completion retained original deadline", access.openDeadline)
				}
				if err := storage.SyncMetadata(context.Background()); err != nil {
					t.Fatal(err)
				}
				// Only a genuine second O_EXCL create fails; the first one must
				// return its handle rather than making the caller replay it.
				_, _, _, status = root.Create(context.Background(), "committed", syscall.O_EXCL|syscall.O_CREAT, 0644, &gofuse.EntryOut{})
				if status != syscall.EEXIST {
					t.Fatal("second exclusive create", status)
				}
			})
		}
	}
}

func TestCreateCompletionFailureDoesNotUseOriginalCancellation(t *testing.T) {
	for _, remote := range []bool{false, true} {
		for _, openError := range []error{context.Canceled, syscall.EINTR, syscall.EIO} {
			t.Run(fmt.Sprintf("remote=%t/error=%v", remote, openError), func(t *testing.T) {
				root, _ := metadataFixture(t)
				storage := fixtureStorage(root)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				access := &createCompletionAccess{Access: storage, cancel: cancel, remote: remote, openError: openError}
				root.FS = access
				_, handle, _, status := root.Create(ctx, "committed", syscall.O_EXCL|syscall.O_CREAT, 0644, &gofuse.EntryOut{})
				if status != syscall.EIO || handle != nil {
					t.Fatalf("postcommit failure became retryable: status=%v handle=%v", status, handle)
				}
				if _, err := storage.Namespace().LookupAttr(1, "committed"); err != nil {
					t.Fatal("accepted create disappeared", err)
				}
			})
		}
	}
}

func TestCreateCancellationBeforeCommitStillInterrupts(t *testing.T) {
	root, _ := metadataFixture(t)
	storage := fixtureStorage(root)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, handle, _, status := root.Create(ctx, "not-created", syscall.O_EXCL|syscall.O_CREAT, 0644, &gofuse.EntryOut{})
	if status != syscall.EINTR || handle != nil {
		t.Fatal("precommit cancellation", status, handle)
	}
	if _, err := storage.Namespace().LookupAttr(1, "not-created"); !errors.Is(err, meta.ErrNotFound) {
		t.Fatal("canceled request created a name", err)
	}
}
