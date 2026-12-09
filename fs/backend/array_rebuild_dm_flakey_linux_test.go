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

// TestArrayRebuildDMFlakeyMemberFailsClosedAndResumes runs a real background
// rebuild against an empty loop+dm+ext4 replacement member, then switches that
// member's table from linear to dm-flakey while the rebuild is paused. The
// flakey target alternates a healthy window with a genuine kernel EIO window;
// it is not an application error injected through the Backend interface.
//
// The test requires:
//   - the rebuild to stop with a durable failed state and a nonempty resumable
//     cursor while the replacement device is intermittently failing;
//   - writes that overlap the replacement to either commit and read back, or
//     fail closed with ErrArrayUnavailable plus the real kernel denial, never
//     publishing a readable record on failure;
//   - seeded and successful concurrent objects to remain readable through the
//     surviving layout members;
//   - restoring linear, fsck, and resuming the same sidecar to converge to
//     complete with byte-identical readback and equal commit records on every
//     selected member; and
//   - a fresh Array open to read every object after convergence.
//
// This is same-host Linux loop/dm kernel evidence. It is not a physical
// hot-swap, torn write, cache-loss, cross-host or power-loss qualification.
func TestArrayRebuildDMFlakeyMemberFailsClosedAndResumes(t *testing.T) {
	base := os.Getenv("CPFS_ARRAY_DM_ROOT")
	if base == "" {
		t.Skip("set CPFS_ARRAY_DM_ROOT to an isolated disk2/disk4 directory; the test needs root, losetup, dmsetup and mount")
	}
	if os.Geteuid() != 0 {
		t.Skip("device-mapper flakey-fault injection requires root")
	}
	for _, binary := range []string{"losetup", "dmsetup", "mkfs.ext4", "mount", "umount", "e2fsck"} {
		if _, err := exec.LookPath(binary); err != nil {
			t.Skipf("device-mapper flakey-fault injection requires %s: %v", binary, err)
		}
	}
	targets, err := dmIOCombined("dmsetup", "targets")
	if err != nil || !strings.Contains(targets, "flakey") {
		t.Skipf("dm-flakey target is unavailable: err=%v targets=%s", err, strings.TrimSpace(targets))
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
			root, err := os.MkdirTemp(base, "array-rebuild-flakey-"+c.level+"-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("retained dm-flakey rebuild evidence: %s", root)
			ctx := context.Background()
			faulty := newDMIOMemberNamed(t, root, "member-0")
			directories := make([]string, c.n)
			directories[0] = faulty.memberDirectory
			for i := 1; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
			}
			temp := filepath.Join(root, "tmp")
			if err := os.MkdirAll(temp, 0o700); err != nil {
				t.Fatal(err)
			}
			options := ArrayOptions{ID: "rebuild-flakey-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: temp, Parallel: c.n}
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
			seeded := make(map[string][]byte, 12)
			for i := 0; i < 12; i++ {
				key := fmt.Sprintf("chunks/flakey-seed-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 5}[i%4])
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
			done := make(chan rebuildResult, 1)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
				done <- rebuildResult{status: status, err: err}
			}()
			select {
			case <-pause:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not reach the dm-flakey fault window")
			}
			// Install the real intermittent fault while the rebuilder is parked
			// between objects. The target's windows are whole seconds; wait for
			// the first real down window before allowing the next object write.
			faulty.injectFlakey(t, time.Second, time.Second)
			if !faulty.waitBlockError(5 * time.Second) {
				t.Fatal("dm-flakey did not enter its EIO window before the rebuild resumed")
			}
			resumeOnce.Do(func() { close(resume) })

			var first rebuildResult
			select {
			case first = <-done:
			case <-time.After(90 * time.Second):
				t.Fatal("rebuild did not stop while the replacement device returned intermittent EIO")
			}
			if first.err == nil {
				t.Fatalf("rebuild reported success while dm-flakey returned EIO: %+v", first.status)
			}
			if !errors.Is(first.err, syscall.EIO) && !strings.Contains(strings.ToLower(first.err.Error()), "input/output error") && !strings.Contains(strings.ToLower(first.err.Error()), "read-only file system") {
				t.Fatalf("rebuild error %v does not carry the real dm-flakey denial", first.err)
			}
			if first.status.State != arrayRebuildFailed || first.status.Failed == 0 || first.status.Cursor == "" || first.status.Processed == 0 {
				t.Fatalf("flakey rebuild did not retain a resumable failed cut: %+v", first.status)
			}
			if !faulty.waitBlockError(10 * time.Second) {
				t.Fatalf("dm device %s did not expose an EIO window", faulty.device)
			}
			faulty.clearPageCache(t)

			// Exercise writes across several flakey cycles. Successes are valid
			// only when their exact payload reads back; a real EIO must be a
			// definite ErrArrayUnavailable with no readable record.
			selected, independent := rebuildOnlineFaultKeys(a, 0)
			if len(selected) == 0 {
				t.Fatal("fixture found no key selecting the flakey replacement member")
			}
			visible := make(map[string][]byte, len(seeded)+16)
			for key, payload := range seeded {
				visible[key] = payload
			}
			failed := make([]string, 0, len(selected))
			definiteFailure := false
			for round := 0; round < 6; round++ {
				candidates := append(append([]string{}, selected...), independent...)
				for i, key := range candidates {
					payload := arrayRebuildPayload(fmt.Sprintf("%s-round-%d", key, round), 1536+i)
					err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
					if err == nil {
						visible[key] = payload
						continue
					}
					if !errors.Is(err, ErrArrayUnavailable) {
						t.Fatalf("overlapping write %s failed %v, want ErrArrayUnavailable", key, err)
					}
					text := strings.ToLower(err.Error())
					if !errors.Is(err, syscall.EIO) && !strings.Contains(text, "input/output error") && !strings.Contains(text, "read-only file system") {
						t.Fatalf("overlapping write %s did not surface the real dm-flakey denial: %v", key, err)
					}
					definiteFailure = true
					failed = append(failed, key)
				}
			}
			if !definiteFailure {
				t.Fatal("no overlapping write failed closed during the intermittent dm-flakey window")
			}
			for key, payload := range visible {
				if got, err := readArrayPayload(ctx, a, key); err != nil || !bytes.Equal(got, payload) {
					t.Fatalf("successful/seeded object %s readback differs during the flakey window: err=%v", key, err)
				}
			}
			for _, key := range failed {
				if _, ok := visible[key]; ok {
					continue
				}
				for i := range locals {
					if _, err := locals[i].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("failed write %s left a record on member %d: %v", key, i, err)
					}
				}
			}

			faulty.recover(t)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
			if err != nil {
				t.Fatalf("resume rebuild after restoring the flakey device: %v status=%+v", err, resumed)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 || resumed.Processed != resumed.Total {
				t.Fatalf("resumed flakey rebuild did not converge: %+v", resumed)
			}
			for key, payload := range visible {
				got := readArray(t, a, key)
				if !bytes.Equal(got, payload) {
					t.Fatalf("post-convergence readback %s differs", key)
				}
				verifyArrayRebuildParts(t, a, key)
				assertDMTwoFaultRecordCopies(t, a, locals, key)
			}
			for _, key := range failed {
				if _, ok := visible[key]; ok {
					continue
				}
				if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("failed write %s became readable after convergence: %v", key, err)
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
				t.Fatalf("reopen array: %v", err)
			}
			for key, payload := range visible {
				got := readArray(t, reopened, key)
				if !bytes.Equal(got, payload) {
					t.Fatalf("reopened readback %s differs", key)
				}
			}
		})
	}
}
