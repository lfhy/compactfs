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

// TestArrayRebuildDMErrorSustainedOnlineWrites keeps selected and independent
// writers active for an operator-declared bounded window while a real rebuild
// is running against a loop+device-mapper+ext4 replacement whose table is
// switched to the genuine kernel error target.
//
// The environment contract is intentionally explicit:
//
//	CPFS_ARRAY_DM_ROOT=/srv/compactfs-xfs/disk4/<isolated-root>
//	CPFS_ARRAY_DM_SUSTAINED_WINDOW=30s
//
// The window is limited to 5s..5m. The test is skipped without a root. Every
// successful write must read back byte-for-byte. Every failed write must be
// ErrArrayUnavailable carrying the real kernel EIO/read-only denial and must
// leave either the previous successful representation or no record. At least
// one definite failure must occur while the rebuild goroutine is still active.
// The same state directory is then resumed after linear recovery/fsck/remount
// and a fresh Array open must read every retained object.
//
// This is same-host kernel-fault evidence, not physical hot swap, torn-write,
// controller-cache/power-loss, cross-host, 24h or formal-performance proof.
func TestArrayRebuildDMErrorSustainedOnlineWrites(t *testing.T) {
	base := os.Getenv("CPFS_ARRAY_DM_ROOT")
	if base == "" {
		t.Skip("set CPFS_ARRAY_DM_ROOT and CPFS_ARRAY_DM_SUSTAINED_WINDOW to an isolated disk2/disk4 directory; the test needs root, losetup, dmsetup and mount")
	}
	windowRaw := strings.TrimSpace(os.Getenv("CPFS_ARRAY_DM_SUSTAINED_WINDOW"))
	if windowRaw == "" {
		t.Skip("set CPFS_ARRAY_DM_SUSTAINED_WINDOW=5s..5m for the sustained online-fault gate")
	}
	window, err := time.ParseDuration(windowRaw)
	if err != nil || window < 5*time.Second || window > 5*time.Minute {
		t.Fatalf("CPFS_ARRAY_DM_SUSTAINED_WINDOW must be a duration in 5s..5m, got %q", windowRaw)
	}
	if os.Geteuid() != 0 {
		t.Skip("device-mapper IO-error injection requires root")
	}
	for _, binary := range []string{"losetup", "dmsetup", "mkfs.ext4", "mount", "umount", "e2fsck"} {
		if _, err := exec.LookPath(binary); err != nil {
			t.Skipf("device-mapper IO-error injection requires %s: %v", binary, err)
		}
	}
	base, err = filepath.Abs(base)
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
			root, err := os.MkdirTemp(base, "array-rebuild-error-sustained-"+c.level+"-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("retained sustained dm-error rebuild evidence: %s", root)
			ctx := context.Background()
			faulty := newDMIOMemberNamed(t, root, "member-0")
			directories := make([]string, c.n)
			directories[0] = faulty.memberDirectory
			for i := 1; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
			}
			tempDirectory := filepath.Join(root, "tmp")
			if err := os.MkdirAll(tempDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			options := ArrayOptions{ID: "rebuild-error-sustained-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: tempDirectory, Parallel: c.n}
			locals := make([]*Local, c.n)
			for i, directory := range directories {
				local, err := NewLocal(directory)
				if err != nil {
					t.Fatalf("open member %d: %v", i, err)
				}
				locals[i] = local
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			seeded := make(map[string][]byte, 18)
			for i := 0; i < 18; i++ {
				key := fmt.Sprintf("chunks/error-sustained-seed-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 11}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}
			if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directories[0], 0o700); err != nil {
				t.Fatal(err)
			}
			stateDirectory := filepath.Join(root, "rebuild-state")
			selected, independent := rebuildOnlineFaultKeys(a, 0)
			if len(selected) == 0 {
				t.Fatal("fixture found no key selecting the failed replacement member")
			}
			keys := append(append([]string(nil), selected...), independent...)
			if len(keys) < 4 {
				t.Fatalf("sustained fixture has only %d candidate keys", len(keys))
			}

			pause := make(chan struct{})
			resume := make(chan struct{})
			var pauseOnce, resumeOnce sync.Once
			var steps atomic.Int32
			arrayRebuildStepHook = func(string) error {
				if steps.Add(1) == 4 {
					pauseOnce.Do(func() { close(pause) })
					<-resume
				}
				return nil
			}
			defer func() { arrayRebuildStepHook = nil }()

			type rebuildResult struct {
				status ArrayRebuildStatus
				err    error
			}
			rebuildDone := make(chan rebuildResult, 1)
			var rebuildActive atomic.Bool
			rebuildActive.Store(true)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
				rebuildActive.Store(false)
				rebuildDone <- rebuildResult{status: status, err: err}
			}()
			select {
			case <-pause:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not reach the sustained dm-error window")
			}
			faulty.injectError(t)
			faulty.assertError(t)
			faulty.clearPageCache(t)

			workerKeys := make([][]sustainedDMErrorJob, 4)
			for i, key := range keys {
				workerKeys[i%len(workerKeys)] = append(workerKeys[i%len(workerKeys)], sustainedDMErrorJob{key: key})
			}
			var resultMu sync.Mutex
			latest := make(map[string][]byte, len(keys))
			var successes, failures, overlapFailures atomic.Int64
			firstWrite := make(chan struct{})
			var firstWriteOnce sync.Once
			writerCtx, cancelWriters := context.WithCancel(ctx)
			defer cancelWriters()
			var writers sync.WaitGroup
			for worker := range workerKeys {
				writers.Add(1)
				go func(worker int) {
					defer writers.Done()
					deadline := time.Now().Add(window)
					var version int64
					for time.Now().Before(deadline) && writerCtx.Err() == nil {
						for _, job := range workerKeys[worker] {
							if !time.Now().Before(deadline) || writerCtx.Err() != nil {
								break
							}
							version++
							payload := arrayRebuildPayload(fmt.Sprintf("%s-version-%d", job.key, version), 1536+int(version%4096))
							overlap := rebuildActive.Load()
							firstWriteOnce.Do(func() { close(firstWrite) })
							err := a.Put(ctx, job.key, bytes.NewReader(payload), int64(len(payload)))
							if err == nil {
								got, readErr := readArrayPayload(ctx, a, job.key)
								if readErr != nil || !bytes.Equal(got, payload) {
									t.Errorf("worker=%d key=%s immediate readback mismatch err=%v", worker, job.key, readErr)
									return
								}
								resultMu.Lock()
								latest[job.key] = append([]byte(nil), payload...)
								resultMu.Unlock()
								successes.Add(1)
								continue
							}
							if !errors.Is(err, ErrArrayUnavailable) {
								t.Errorf("worker=%d key=%s failure=%v, want ErrArrayUnavailable", worker, job.key, err)
								return
							}
							text := strings.ToLower(err.Error())
							if !errors.Is(err, syscall.EIO) && !strings.Contains(text, "input/output error") && !strings.Contains(text, "read-only file system") {
								t.Errorf("worker=%d key=%s failure does not carry real kernel denial: %v", worker, job.key, err)
								return
							}
							failures.Add(1)
							if overlap {
								overlapFailures.Add(1)
							}
						}
					}
				}(worker)
			}
			select {
			case <-firstWrite:
			case <-time.After(10 * time.Second):
				cancelWriters()
				writers.Wait()
				t.Fatal("sustained writers did not begin")
			}
			resumeOnce.Do(func() { close(resume) })

			var first rebuildResult
			select {
			case first = <-rebuildDone:
			case <-time.After(90 * time.Second):
				cancelWriters()
				writers.Wait()
				t.Fatal("rebuild did not stop while the replacement device returned EIO")
			}
			if first.err == nil {
				cancelWriters()
				writers.Wait()
				t.Fatalf("rebuild reported success while the dm error target returned EIO: %+v", first.status)
			}
			firstText := strings.ToLower(first.err.Error())
			if !errors.Is(first.err, syscall.EIO) && !strings.Contains(firstText, "input/output error") && !strings.Contains(firstText, "read-only file system") {
				cancelWriters()
				writers.Wait()
				t.Fatalf("rebuild failure %v does not carry the real kernel denial", first.err)
			}
			if first.status.State != arrayRebuildFailed || first.status.Failed == 0 {
				cancelWriters()
				writers.Wait()
				t.Fatalf("dm-error rebuild did not retain a durable failed state: %+v", first.status)
			}

			writers.Wait()
			cancelWriters()
			if failures.Load() == 0 {
				t.Fatal("sustained window produced no definite real-EIO write failure")
			}
			if overlapFailures.Load() == 0 {
				t.Fatal("sustained window produced no definite failure while the rebuild goroutine was active")
			}
			t.Logf("sustained rebuild/dm-error overlap window=%s selected=%d independent=%d successes=%d failures=%d overlap_failures=%d",
				window, len(selected), len(independent), successes.Load(), failures.Load(), overlapFailures.Load())

			for key, payload := range seeded {
				if got, err := readArrayPayload(ctx, a, key); err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs during sustained dm-error fault: err=%v", key, err)
				}
			}
			resultMu.Lock()
			latestCopy := make(map[string][]byte, len(latest))
			for key, payload := range latest {
				latestCopy[key] = append([]byte(nil), payload...)
			}
			resultMu.Unlock()
			for _, job := range flattenSustainedJobs(workerKeys) {
				want, ok := latestCopy[job.key]
				if !ok {
					if _, err := a.Get(ctx, job.key); !errors.Is(err, ErrNotFound) {
						t.Fatalf("failed-only sustained key %s became readable before recovery: %v", job.key, err)
					}
					continue
				}
				got, err := readArrayPayload(ctx, a, job.key)
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("latest successful %s readback differs during fault: err=%v", job.key, err)
				}
			}

			faulty.recover(t)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
			if err != nil {
				t.Fatalf("resume sustained dm-error rebuild after recovery: %v status=%+v", err, resumed)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 || resumed.Processed != resumed.Total {
				t.Fatalf("resumed sustained rebuild did not converge: %+v", resumed)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("post-convergence seeded %s differs", key)
				}
			}
			for key, payload := range latestCopy {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("post-convergence successful %s differs", key)
				}
				verifyArrayRebuildParts(t, a, key)
				assertDMTwoFaultRecordCopies(t, a, locals, key)
			}
			for _, job := range flattenSustainedJobs(workerKeys) {
				if _, ok := latestCopy[job.key]; ok {
					continue
				}
				if _, err := a.Get(ctx, job.key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("failed-only sustained key %s became readable after convergence: %v", job.key, err)
				}
			}

			finalSelected := selected[0]
			finalBody := []byte("sustained online-fault selected write after recovery")
			if err := a.Put(ctx, finalSelected, bytes.NewReader(finalBody), int64(len(finalBody))); err != nil {
				t.Fatalf("selected final write after recovery: %v", err)
			}
			latestCopy[finalSelected] = append([]byte(nil), finalBody...)
			if got := readArray(t, a, finalSelected); !bytes.Equal(got, finalBody) {
				t.Fatalf("selected final readback differs")
			}
			if len(independent) != 0 {
				finalIndependent := independent[0]
				if err := a.Put(ctx, finalIndependent, bytes.NewReader(finalBody), int64(len(finalBody))); err != nil {
					t.Fatalf("independent final write after recovery: %v", err)
				}
				latestCopy[finalIndependent] = append([]byte(nil), finalBody...)
				if got := readArray(t, a, finalIndependent); !bytes.Equal(got, finalBody) {
					t.Fatalf("independent final readback differs")
				}
			}

			reopenOptions := ArrayOptions{ID: options.ID, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: filepath.Join(root, "tmp-reopen"), Parallel: c.n}
			if err := os.MkdirAll(reopenOptions.TempDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for i, directory := range directories {
				local, err := NewLocal(directory)
				if err != nil {
					t.Fatalf("reopen member %d: %v", i, err)
				}
				reopenOptions.Members = append(reopenOptions.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			reopened, err := NewArray(ctx, reopenOptions)
			if err != nil {
				t.Fatalf("reopen sustained array: %v", err)
			}
			for key, payload := range seeded {
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatalf("reopened seeded %s differs", key)
				}
			}
			for key, payload := range latestCopy {
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatalf("reopened successful %s differs", key)
				}
			}
			for _, key := range []string{finalSelected, func() string {
				if len(independent) == 0 {
					return ""
				}
				return independent[0]
			}()} {
				if key == "" {
					continue
				}
				if got := readArray(t, reopened, key); !bytes.Equal(got, finalBody) {
					t.Fatalf("reopened final %s differs", key)
				}
			}
		})
	}
}

type sustainedDMErrorJob struct {
	key string
}

func flattenSustainedJobs(groups [][]sustainedDMErrorJob) []sustainedDMErrorJob {
	var out []sustainedDMErrorJob
	for _, group := range groups {
		out = append(out, group...)
	}
	return out
}
