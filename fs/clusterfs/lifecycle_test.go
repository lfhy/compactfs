package clusterfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

func TestPeerRenamePreservesPendingWritesAndNewName(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprint(staged), func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), staged, 64<<10)
			writer, renamer := fixture.dial("writer", nil), fixture.dial("writer", nil)
			ctx := context.Background()
			file, err := writer.CreateData(ctx, 1, "before", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("before-rename"), 0); err != nil {
				t.Fatal(err)
			}
			if err := renamer.Rename(ctx, file.Inode(), 1, "after"); err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteAt(ctx, []byte("after-rename"), 19); err != nil {
				t.Fatal(err)
			}
			if err := file.Sync(ctx, true); err != nil {
				t.Fatal(err)
			}
			entry, err := renamer.Lookup(ctx, 1, "after")
			if err != nil || entry.Inode != file.Inode() {
				t.Fatalf("flush reverted rename: entry=%+v err=%v", entry, err)
			}
			if _, err := renamer.Lookup(ctx, 1, "before"); !errors.Is(err, meta.ErrNotFound) {
				t.Fatalf("old name resurrected: %v", err)
			}
			want := make([]byte, 31)
			copy(want, "before-rename")
			copy(want[19:], "after-rename")
			got := make([]byte, len(want))
			if _, err := file.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
				t.Fatalf("rename lost file data: %v", err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestClosingSessionRevokesIncompleteUploadWithPeerHandle(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer, peer := f.dial("writer", nil), f.dial("writer", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "closing-upload", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("original data survives closing the upload session")
	if _, err := file.WriteAt(ctx, want, 0); err != nil {
		t.Fatal(err)
	}
	other, err := peer.OpenData(ctx, file.Inode())
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("replacement"), 1024)
	r, err := file.(*File).call(ctx, "write.plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
	if err != nil {
		t.Fatal(err)
	}
	p := r.Plan
	pipeReader, pipeWriter := io.Pipe()
	defer pipeReader.Close()
	defer pipeWriter.Close()
	uploadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(uploadCtx, http.MethodPut, f.http.URL+"/v1/files/"+p.ID, pipeReader)
	if err != nil {
		t.Fatal(err)
	}
	req.ContentLength = int64(len(payload))
	if err := cluster.SignRequest(req, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "session-close-upload"}); err != nil {
		t.Fatal(err)
	}
	status := make(chan int, 1)
	go func() {
		resp, err := writer.http.Do(req)
		if err != nil {
			status <- 0
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		status <- resp.StatusCode
	}()
	if _, err := pipeWriter.Write(payload[:512]); err != nil {
		t.Fatal(err)
	}
	// The plan mutex proves the actual HTTP handler reached body processing.
	deadline := time.Now().Add(time.Second)
	for {
		f.server.mu.Lock()
		active := f.server.plans[p.ID]
		f.server.mu.Unlock()
		if active != nil && !active.mu.TryLock() {
			break
		}
		if active != nil {
			active.mu.Unlock()
		}
		if time.Now().After(deadline) {
			t.Fatal("HTTP upload did not enter body processing")
		}
		time.Sleep(time.Millisecond)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pipeWriter.Write(payload[512:]); err != nil {
		t.Fatal(err)
	}
	_ = pipeWriter.Close()
	select {
	case code := <-status:
		if code == http.StatusOK {
			t.Fatal("closed session's incomplete upload was applied")
		}
	case <-uploadCtx.Done():
		t.Fatal("upload did not terminate after session close")
	}
	got := make([]byte, len(want))
	if _, err := other.ReadAt(ctx, got, 0); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("upload mutated file after session close: %v", err)
	}
	if err := other.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
