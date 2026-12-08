package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// TestArrayRebuildMemberLossFailsClosedAndResumes proves the online rebuild
// stops at the first object it can no longer decode when more members are lost
// while a replacement is already rebuilding. For RAID5 a four-member group has
// three data shards; losing two healthy members while the replacement is still
// empty leaves only one readable shard, so Repair must fail with
// ErrArrayUnavailable instead of publishing a guessed layout. The durable state
// must keep the previous cursor, restoring the members must let the same state
// directory resume, and every seeded object must read back byte-identically.
func TestArrayRebuildMemberLossFailsClosedAndResumes(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	options := ArrayOptions{ID: "rebuild-member-loss", Level: "raid5", TempDir: t.TempDir(), Parallel: 4}
	directories := make([]string, 4)
	for i := range directories {
		directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
		local, err := NewLocal(directories[i])
		if err != nil {
			t.Fatal(err)
		}
		options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
	}
	a, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	seeded := make(map[string][]byte)
	for i := 0; i < 12; i++ {
		key := fmt.Sprintf("chunks/loss-%02d", i)
		payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		seeded[key] = payload
	}
	if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directories[0], 0o755); err != nil {
		t.Fatal(err)
	}

	paused := make(chan struct{})
	release := make(chan struct{})
	var pausedOnce, releaseOnce sync.Once
	arrayRebuildStepHook = func(string) error {
		if _, err := os.Stat(filepath.Join(directories[0], arrayPrefix+"superblock")); err == nil {
			pausedOnce.Do(func() { close(paused) })
			<-release
		}
		return nil
	}
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	defer func() { arrayRebuildStepHook = nil }()

	stateDirectory := filepath.Join(root, "rebuild-state")
	firstDone := make(chan struct {
		status ArrayRebuildStatus
		err    error
	}, 1)
	go func() {
		status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
		firstDone <- struct {
			status ArrayRebuildStatus
			err    error
		}{status, err}
	}()
	select {
	case <-paused:
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild did not initialize the replacement superblock")
	}
	// Lose two healthy members while the rebuild is paused. The replacement is
	// still empty, so the group drops below its three readable data shards.
	// Move each member tree aside and put a regular file at its configured path.
	// Local recreates a missing directory on the next Put, which would silently
	// resurrect a detached member; a non-directory path keeps the loss real until
	// the operator restores the tree.
	for _, index := range []int{1, 2} {
		if err := os.Rename(directories[index], directories[index]+".lost"); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(directories[index], []byte("detached member\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	releaseOnce.Do(func() { close(release) })

	var failed ArrayRebuildStatus
	select {
	case result := <-firstDone:
		if !errors.Is(result.err, ErrArrayUnavailable) {
			t.Fatalf("rebuild after member loss err=%v status=%+v", result.err, result.status)
		}
		failed = result.status
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild did not fail after member loss")
	}
	if failed.State != arrayRebuildFailed || failed.Failed != 1 || failed.LastError == "" {
		t.Fatalf("failed rebuild status=%+v", failed)
	}
	if failed.Total != len(seeded) || failed.Cursor == "" || failed.Processed == failed.Total {
		t.Fatalf("failed rebuild did not keep a resumable cursor: %+v", failed)
	}
	keys := make([]string, 0, len(seeded))
	for key := range seeded {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if failed.Cursor >= keys[len(keys)-1] {
		t.Fatalf("failed rebuild cursor %q did not stop before the tail", failed.Cursor)
	}

	for _, index := range []int{1, 2} {
		if err := os.Remove(directories[index]); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(directories[index]+".lost", directories[index]); err != nil {
			t.Fatal(err)
		}
	}
	status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
	if err != nil {
		t.Fatalf("resume rebuild after restoring members: %v status=%+v", err, status)
	}
	if status.State != arrayRebuildComplete || status.Processed != len(seeded) || status.Failed != 0 {
		t.Fatalf("resumed rebuild status=%+v", status)
	}
	if status.Repaired != len(seeded)-failed.Processed {
		t.Fatalf("resumed repaired=%d want remaining=%d", status.Repaired, len(seeded)-failed.Processed)
	}

	reopened, err := NewArray(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		got, err := reopened.Get(ctx, key)
		if err != nil {
			t.Fatalf("read %s after rebuild: %v", key, err)
		}
		payload, err := io.ReadAll(got)
		closeErr := got.Close()
		if err != nil {
			t.Fatalf("read %s payload: %v", key, err)
		}
		if closeErr != nil {
			t.Fatalf("close %s payload: %v", key, closeErr)
		}
		if !bytes.Equal(payload, seeded[key]) {
			t.Fatalf("%s differs after rebuild: got=%d want=%d bytes", key, len(payload), len(seeded[key]))
		}
	}
}
