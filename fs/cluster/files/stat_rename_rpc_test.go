package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
	"github.com/lfhy/compactfs/fs/meta"
)

type statRenameBlockingFile struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *statRenameBlockingFile) Stat(ctx context.Context) (meta.Entry, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.Stat(ctx)
	case <-ctx.Done():
		return meta.Entry{}, ctx.Err()
	}
}

// TestRemoteRenamePreservesPendingSharedStat covers the real HTTP/WebSocket
// RPC path for a retained zero-reference cached file. Stat has already entered
// the shared file lock when rename starts; rename must wait for that data-file
// operation, close the replaced object, and only then publish the new name.
func TestRemoteRenamePreservesPendingSharedStat(t *testing.T) {
	for _, method := range []string{"rename", "rename_entry"} {
		t.Run(method, func(t *testing.T) {
			for _, staged := range []bool{false, true} {
				t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
					fixture := newIntegrationFixture(t, t.TempDir(), staged, 64<<10)
					writer := fixture.dial("writer", nil)
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()

					target, err := writer.CreateData(ctx, 1, "target", 0)
					if err != nil {
						t.Fatal(err)
					}
					oldPayload := []byte("old target survives until rename")
					if n, err := target.WriteAt(ctx, oldPayload, 0); err != nil || n != len(oldPayload) {
						t.Fatalf("write old target n=%d err=%v", n, err)
					}

					fixture.server.mu.Lock()
					shared := fixture.server.files[target.Inode()]
					refs := 0
					if shared != nil {
						refs = shared.refs
					}
					if shared == nil || refs != 1 {
						fixture.server.mu.Unlock()
						t.Fatalf("target open cache state=%+v refs=%d", shared, refs)
					}
					// Model a retained, linkless cache object without issuing a
					// synthetic client error. The data handle remains real; only
					// the server's last-handle bookkeeping is reduced to zero.
					delete(fixture.server.handles, target.(*File).id)
					shared.refs = 0
					blocked := &statRenameBlockingFile{
						DataFile: shared.file,
						entered:  make(chan struct{}),
						release:  make(chan struct{}),
					}
					shared.file = blocked
					fixture.server.mu.Unlock()
					t.Cleanup(func() {
						fixture.server.mu.Lock()
						if fixture.server.files[target.Inode()] == shared {
							delete(fixture.server.files, target.Inode())
							shared.mu.Lock()
							_ = shared.file.CloseLocal(context.Background())
							shared.mu.Unlock()
						}
						fixture.server.mu.Unlock()
					})

					sourcePayload := []byte("replacement published after pending stat")
					source, err := writer.CreateData(ctx, 1, "source", 0)
					if err != nil {
						t.Fatal(err)
					}
					if n, err := source.WriteAt(ctx, sourcePayload, 0); err != nil || n != len(sourcePayload) {
						t.Fatalf("write source n=%d err=%v", n, err)
					}
					if err := source.Sync(ctx, true); err != nil {
						t.Fatal(err)
					}
					if err := source.Close(ctx); err != nil {
						t.Fatal(err)
					}

					var once sync.Once
					unblock := func() { once.Do(func() { close(blocked.release) }) }
					defer unblock()

					statDone := make(chan error, 1)
					go func() {
						entry, err := writer.GetAttr(ctx, target.Inode())
						if err == nil && entry.Inode != target.Inode() {
							err = fmt.Errorf("stat inode=%d want=%d", entry.Inode, target.Inode())
						}
						statDone <- err
					}()
					select {
					case <-blocked.entered:
					case <-ctx.Done():
						t.Fatal("shared stat did not reach the pause")
					}

					renameDone := make(chan error, 1)
					go func() {
						var err error
						if method == "rename" {
							err = writer.Rename(ctx, source.Inode(), 1, "target")
						} else {
							err = writer.RenameEntry(ctx, 1, "source", 1, "target")
						}
						renameDone <- err
					}()
					select {
					case err := <-renameDone:
						t.Fatalf("rename finished before pending stat completed: %v", err)
					case <-time.After(50 * time.Millisecond):
					}

					unblock()
					select {
					case err := <-statDone:
						if err != nil {
							t.Fatalf("pending stat: %v", err)
						}
					case <-ctx.Done():
						t.Fatal("pending stat did not finish")
					}
					select {
					case err := <-renameDone:
						if err != nil {
							t.Fatalf("rename: %v", err)
						}
					case <-ctx.Done():
						t.Fatal("rename did not finish")
					}

					replaced, err := writer.Lookup(ctx, 1, "target")
					if err != nil || replaced.Inode != source.Inode() {
						t.Fatalf("target after rename: %+v source=%d err=%v", replaced, source.Inode(), err)
					}
					if _, err := writer.Lookup(ctx, 1, "source"); !errors.Is(err, meta.ErrNotFound) {
						t.Fatalf("source after rename: %v", err)
					}
					reopened, err := writer.OpenData(ctx, replaced.Inode)
					if err != nil {
						t.Fatal(err)
					}
					got := make([]byte, len(sourcePayload))
					if n, err := reopened.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, sourcePayload) {
						t.Fatalf("reopened replacement n=%d err=%v equal=%t", n, err, bytes.Equal(got, sourcePayload))
					}
					if err := reopened.Close(ctx); err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}
