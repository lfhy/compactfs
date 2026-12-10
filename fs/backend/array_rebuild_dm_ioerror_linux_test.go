//go:build linux

package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestArrayRebuildDMIOErrorDuringWrite uses a real device-mapper member for the
// replacement directory. After the background rebuild has initialized the
// replacement superblock, the member's table is switched from linear to error
// and independent writer goroutines start selected and independent new writes
// before the rebuild is released from its step hook. Thus writes overlap the
// still-running rebuild. The rebuild must stop with a persisted failed state,
// selected writes must return ErrArrayUnavailable plus the real kernel denial
// without publishing records, independent writes must commit and read back,
// and committed data must stay readable. The same state directory resumes after
// the operator unmounts, restores linear, runs e2fsck and remounts.
//
// This is same-host real block-device IO-error evidence during rebuild. It is
// not a physical hot swap, torn write, cross-host or power-loss result.
func TestArrayRebuildDMIOErrorDuringWrite(t *testing.T) {
	base := os.Getenv("CPFS_ARRAY_DM_ROOT")
	if base == "" {
		t.Skip("set CPFS_ARRAY_DM_ROOT to an isolated disk2/disk4 directory; the test needs root, losetup, dmsetup and mount")
	}
	if os.Geteuid() != 0 {
		t.Skip("device-mapper IO-error injection requires root")
	}
	for _, binary := range []string{"losetup", "dmsetup", "mkfs.ext4", "mount", "umount", "e2fsck"} {
		if _, err := exec.LookPath(binary); err != nil {
			t.Skipf("device-mapper IO-error injection requires %s: %v", binary, err)
		}
	}
	base, err := filepath.Abs(base)
	if err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(base)
	if err != nil || resolved != base {
		t.Fatalf("artifact root must be an existing symlink-free directory: %s %v", base, err)
	}
	if !(strings.HasPrefix(base, "/srv/compactfs-xfs/disk2/") || strings.HasPrefix(base, "/srv/compactfs-xfs/disk4/")) {
		t.Fatalf("artifact root must be an isolated disk2/disk4 descendant: %s", base)
	}
	if info, err := os.Stat(base); err != nil || !info.IsDir() {
		t.Fatalf("artifact root must be an existing directory: %v", err)
	}

	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid10", 6, 0, 0, 0},
		{"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root, err := os.MkdirTemp(base, "array-rebuild-dmio-"+c.level+"-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("retained device-mapper rebuild evidence: %s", root)
			ctx := context.Background()
			faulty := newDMIOMember(t, root)
			directories := make([]string, c.n)
			directories[0] = faulty.memberDirectory
			for i := 1; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
			}
			tempDirectory := filepath.Join(root, "tmp")
			if err := os.MkdirAll(tempDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			options := ArrayOptions{ID: "rebuild-dmio-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: tempDirectory, Parallel: c.n}
			locals := make([]*Local, c.n)
			for i, directory := range directories {
				local, err := NewLocal(directory)
				if err != nil {
					t.Fatal(err)
				}
				locals[i] = local
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			seeded := make(map[string][]byte)
			for i := 0; i < 18; i++ {
				key := fmt.Sprintf("chunks/rebuild-dmio-seed-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 7}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}
			if err := os.Rename(faulty.memberDirectory, faulty.memberDirectory+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(faulty.memberDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			stateDirectory := filepath.Join(root, "rebuild-state")
			selected, independent := rebuildWriteKeys(a)
			if len(selected) == 0 {
				t.Fatal("fixture found no key selecting the dm-backed replacement member")
			}
			type writeJob struct {
				key      string
				payload  []byte
				selected bool
			}
			jobs := make([]writeJob, 0, len(selected)+len(independent))
			for _, key := range selected {
				jobs = append(jobs, writeJob{key: key, selected: true, payload: append([]byte("rebuild dm EIO selected write: "+key+"\n"), bytes.Repeat([]byte(key), 137)...)})
			}
			for _, key := range independent {
				jobs = append(jobs, writeJob{key: key, payload: append([]byte("rebuild dm EIO independent write: "+key+"\n"), bytes.Repeat([]byte(key), 137)...)})
			}
			type writeOutcome struct {
				job writeJob
				err error
			}
			writersStarted := make(chan struct{})
			writersDone := make(chan []writeOutcome, 1)
			var writersStartedOnce sync.Once
			startWriters := func() {
				var wg sync.WaitGroup
				var mu sync.Mutex
				outcomes := make([]writeOutcome, 0, len(jobs))
				for worker := 0; worker < 4; worker++ {
					wg.Add(1)
					go func(worker int) {
						defer wg.Done()
						for i := worker; i < len(jobs); i += 4 {
							job := jobs[i]
							writersStartedOnce.Do(func() { close(writersStarted) })
							err := a.Put(ctx, job.key, bytes.NewReader(job.payload), int64(len(job.payload)))
							mu.Lock()
							outcomes = append(outcomes, writeOutcome{job: job, err: err})
							mu.Unlock()
						}
					}(worker)
				}
				go func() {
					wg.Wait()
					writersDone <- outcomes
				}()
			}
			entered := make(chan struct{})
			var enteredOnce atomic.Bool
			arrayRebuildStepHook = func(string) error {
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err == nil {
					if enteredOnce.CompareAndSwap(false, true) {
						faulty.injectError(t)
						startWriters()
						close(entered)
						select {
						case <-writersStarted:
						case <-time.After(10 * time.Second):
							return fmt.Errorf("overlapping writers did not start before the rebuild resumed")
						}
					}
				}
				return nil
			}
			defer func() { arrayRebuildStepHook = nil }()

			type rebuildResult struct {
				status ArrayRebuildStatus
				err    error
			}
			first := make(chan rebuildResult, 1)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
				first <- rebuildResult{status, err}
			}()
			select {
			case <-entered:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild never initialized the dm-backed replacement member")
			}
			var down rebuildResult
			select {
			case down = <-first:
			case <-time.After(60 * time.Second):
				t.Fatal("rebuild did not stop after the dm IO error")
			}
			if down.err == nil {
				t.Fatalf("rebuild reported success while the dm member returned EIO: %+v", down.status)
			}
			if !errors.Is(down.err, syscall.EIO) && !strings.Contains(strings.ToLower(down.err.Error()), "input/output error") && !strings.Contains(strings.ToLower(down.err.Error()), "read-only file system") {
				t.Fatalf("rebuild error %v does not carry the device IO error", down.err)
			}
			if down.status.State != arrayRebuildFailed || down.status.Failed == 0 {
				t.Fatalf("rebuild did not persist a failed state: %+v", down.status)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs while the dm member is EIO", key)
				}
			}
			var outcomes []writeOutcome
			select {
			case outcomes = <-writersDone:
			case <-time.After(30 * time.Second):
				t.Fatal("overlapping writers did not finish after the dm IO error")
			}
			if len(outcomes) != len(jobs) {
				t.Fatalf("overlapping writer outcomes=%d want=%d", len(outcomes), len(jobs))
			}
			successful := make(map[string][]byte)
			failed := make([]string, 0, len(selected))
			realFailures := 0
			for _, outcome := range outcomes {
				key, payload := outcome.job.key, outcome.job.payload
				if outcome.err == nil {
					if outcome.job.selected {
						t.Fatalf("selected write %s succeeded despite the hard dm EIO table", key)
					}
					successful[key] = payload
					continue
				}
				if !errors.Is(outcome.err, ErrArrayUnavailable) {
					t.Fatalf("overlapping write %s error=%v, want ErrArrayUnavailable", key, outcome.err)
				}
				text := strings.ToLower(outcome.err.Error())
				if !errors.Is(outcome.err, syscall.EIO) && !strings.Contains(text, "input/output error") && !strings.Contains(text, "read-only file system") {
					t.Fatalf("overlapping write %s did not surface the real device error: %v", key, outcome.err)
				}
				realFailures++
				failed = append(failed, key)
				for i := range locals {
					if _, statErr := locals[i].Stat(ctx, arrayRecordKey(key)); !errors.Is(statErr, ErrNotFound) {
						t.Fatalf("member %d published a rejected record %s: %v", i, key, statErr)
					}
				}
			}
			if realFailures == 0 {
				t.Fatal("no overlapping write failed with the real dm error while the rebuild was active")
			}
			for _, key := range independent {
				if _, ok := successful[key]; !ok {
					t.Fatalf("independent write %s did not survive alongside the dm member fault", key)
				}
			}
			t.Logf("concurrent rebuild/dm EIO overlap: selected=%d independent=%d failed_closed=%d successful=%d", len(selected), len(independent), realFailures, len(successful))

			faulty.recover(t)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatalf("resume rebuild after restoring the dm member: %v", err)
			}
			if resumed.State != arrayRebuildComplete && resumed.State != arrayRebuildIdle {
				t.Fatalf("resumed rebuild state=%+v", resumed)
			}
			if resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 {
				t.Fatalf("resumed rebuild did not converge: %+v", resumed)
			}
			for key, payload := range successful {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("successful overlapping write %s readback differs after recovery", key)
				}
			}
			for _, key := range failed {
				if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("rejected overlapping write %s became readable after recovery: %v", key, err)
				}
			}
			finalKey := "chunks/rebuild-dmio-final"
			finalBody := []byte("write after the dm member recovered and rebuild converged")
			if err := a.Put(ctx, finalKey, bytes.NewReader(finalBody), int64(len(finalBody))); err != nil {
				t.Fatalf("write after rebuild recovery: %v", err)
			}
			if got := readArray(t, a, finalKey); !bytes.Equal(got, finalBody) {
				t.Fatalf("final readback differs: %q", got)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs after rebuild recovery", key)
				}
			}
		})
	}
}
