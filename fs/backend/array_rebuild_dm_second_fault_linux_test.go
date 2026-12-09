//go:build linux

package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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

// TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes exercises two real
// loop+dm+ext4 members. Member 0 is the empty replacement; member 1 is a
// healthy original mirror/RAID/EC member. The rebuild is allowed to repair a
// few objects, writes are committed while it is paused, then member 0's table
// is switched from linear to error. Once the rebuild has persisted that
// failure, member 1's table is also switched to error.
//
// The four layouts cover the three distinct group semantics:
//   - RAID10 fails reads only for the fully failed mirror pair [0,1];
//   - RAID50 group [0,1,2] loses two of three members, so that group's reads
//     return ErrArrayUnavailable while group [3,4,5] keeps serving;
//   - RAID60 group [0,1,2,3] loses two of four members and its two-parity
//     rebuild still reads every object; only writes fail closed;
//   - EC(k=4,m=2) reads continue at its two-loss tolerance boundary, while
//     every EC write fails closed because publication requires all selected
//     members.
//
// The assertions keep the second failure fail closed:
//   - the durable sidecar remains failed with the exact cursor/processed cut
//     of the first failure, never advancing over the failed key;
//   - reads follow the layout's real tolerance boundary and never return
//     corrupt bytes;
//   - writes that need a fully failed group fail closed with ErrArrayUnavailable
//     and a real device error, while writes to an intact group still commit;
//   - failed writes leave no record on any member;
//   - after both tables are restored, fsck and remount, the same state
//     directory resumes to complete/Failed=0 and every seed plus concurrent
//     write reads back byte-for-byte with identical commit records on every
//     selected member.
//
// This is same-host real block-device IO-error evidence. It is not a physical
// hot swap, torn write, cross-host or power-loss qualification.
func TestArrayRebuildTwoDeviceEIOFailsClosedAndResumes(t *testing.T) {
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
		level                  string
		n, group, k, m         int
		failureMembers         []int
		independentMembers     []int
		unavailableReadForLoss bool
	}{
		{"raid10", 6, 0, 0, 0, []int{0, 1}, []int{4, 5}, true},
		{"raid50", 6, 3, 0, 0, []int{0, 1, 2}, []int{3, 4, 5}, true},
		{"raid60", 8, 4, 0, 0, []int{0, 1, 2, 3}, []int{4, 5, 6, 7}, false},
		{"ec", 6, 0, 4, 2, []int{0, 1, 2, 3, 4, 5}, nil, false},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root, err := os.MkdirTemp(base, "array-rebuild-dm2-"+c.level+"-")
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("retained two-device rebuild evidence: %s", root)
			ctx := context.Background()
			faulty0 := newDMIOMemberNamed(t, root, "member-0")
			faulty1 := newDMIOMemberNamed(t, root, "member-1")
			directories := make([]string, c.n)
			directories[0], directories[1] = faulty0.memberDirectory, faulty1.memberDirectory
			for i := 2; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
			}
			tempDirectory := filepath.Join(root, "tmp")
			if err := os.MkdirAll(tempDirectory, 0o700); err != nil {
				t.Fatal(err)
			}
			options := ArrayOptions{ID: "rebuild-dm2-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: tempDirectory, Parallel: c.n}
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

			seededKeys, seeded := seedDMTwoFaultObjects(t, a, c.failureMembers, c.independentMembers)
			failureSeedKeys, independentSeedKeys := dmTwoFaultGroups(t, a, seededKeys, c.failureMembers, c.independentMembers)
			if len(failureSeedKeys) < 3 || (c.independentMembers != nil && len(independentSeedKeys) < 3) {
				t.Fatalf("fixture did not cover layout groups: failure=%v independent=%v", failureSeedKeys, independentSeedKeys)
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
					faulty0.injectError(t)
				}
				return nil
			}
			defer func() { arrayRebuildStepHook = nil }()

			type rebuildResult struct {
				status ArrayRebuildStatus
				err    error
			}
			firstDone := make(chan rebuildResult, 1)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
				firstDone <- rebuildResult{status: status, err: err}
			}()
			select {
			case <-pause:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not reach the paused pre-fault object")
			}

			// These writes land while the replacement is still healthy and the
			// rebuild is paused outside every mutation lock. They must survive
			// the two device failures and be read back after convergence.
			window := make(map[string][]byte)
			for i := 0; i < 6; i++ {
				key := fmt.Sprintf("chunks/dm2-window-%02d", i)
				payload := arrayRebuildPayload(key, []int{37, 1024, 4097, 64<<10 + 11}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("pre-fault concurrent write %s: %v", key, err)
				}
				window[key] = payload
			}
			resumeOnce.Do(func() { close(resume) })

			var first rebuildResult
			select {
			case first = <-firstDone:
			case <-time.After(60 * time.Second):
				t.Fatal("rebuild did not stop after the first device EIO")
			}
			if first.err == nil {
				t.Fatalf("rebuild reported success while the first dm member returned EIO: %+v", first.status)
			}
			if !errors.Is(first.err, syscall.EIO) && !strings.Contains(strings.ToLower(first.err.Error()), "input/output error") && !strings.Contains(strings.ToLower(first.err.Error()), "read-only file system") {
				t.Fatalf("first rebuild error %v does not carry the real device IO error", first.err)
			}
			if first.status.State != arrayRebuildFailed || first.status.Failed == 0 || first.status.Cursor == "" || first.status.Processed == 0 || first.status.Processed >= first.status.Total {
				t.Fatalf("first failed rebuild did not retain a nonempty resumable cut: %+v", first.status)
			}
			statusAfterFirst, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatal(err)
			}
			if statusAfterFirst.State != arrayRebuildFailed || statusAfterFirst.Cursor != first.status.Cursor || statusAfterFirst.Processed != first.status.Processed {
				t.Fatalf("durable sidecar changed after first failure: %+v want %+v", statusAfterFirst, first.status)
			}
			t.Logf("first real EIO cut: state=%s cursor=%q processed=%d/%d failed=%d", statusAfterFirst.State, statusAfterFirst.Cursor, statusAfterFirst.Processed, statusAfterFirst.Total, statusAfterFirst.Failed)

			// Second real device fails after the first rebuild failure is
			// already durable. The sidecar must not advance or claim success.
			faulty1.injectError(t)
			faulty1.assertError(t)
			statusAfterSecond, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatal(err)
			}
			if statusAfterSecond.State != arrayRebuildFailed || statusAfterSecond.Cursor != statusAfterFirst.Cursor || statusAfterSecond.Processed != statusAfterFirst.Processed {
				t.Fatalf("second device failure changed the durable rebuild cut: %+v want %+v", statusAfterSecond, statusAfterFirst)
			}
			// Small ext4 files may still be served from the page cache even
			// after the dm table turns to error. Evict both members' cached
			// data so every following read is a real block-device read.
			evictDMIOMemberCache(t, faulty0)
			evictDMIOMemberCache(t, faulty1)

			// Two real devices are now unreadable. RAID10 with both members
			// of one mirror pair down, and RAID50 with two of its three
			// group members down, cannot return that group's objects.
			// RAID60 still reconstructs from its two parity shards and
			// EC(k=4,m=2) from the remaining four members.
			for _, key := range seededKeys {
				got, err := readArrayPayload(ctx, a, key)
				if c.unavailableReadForLoss && containsAllMembers(a.members(key), c.failureMembers...) {
					if !errors.Is(err, ErrArrayUnavailable) {
						t.Fatalf("%s key %s on the fully failed group err=%v, want ErrArrayUnavailable", c.level, key, err)
					}
					continue
				}
				if err != nil {
					t.Fatalf("read %s with two dm members failed: %v", key, err)
				}
				if !bytes.Equal(got, seeded[key]) {
					t.Fatalf("read %s differs with two dm members failed", key)
				}
			}

			// A write whose selected group contains the two failed members
			// must fail without a record; an intact group must still commit
			// concurrently. EC selects every member, so every write fails.
			failedKeys := keysWithMembers(t, a, "chunks/dm2-fail-", 4, c.failureMembers...)
			independentWriteKeys := make([]string, 0, 4)
			if c.independentMembers != nil {
				independentWriteKeys = keysWithMembers(t, a, "chunks/dm2-independent-", 4, c.independentMembers...)
			}
			for _, key := range failedKeys {
				payload := arrayRebuildPayload(key, 2048)
				err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
				if !errors.Is(err, ErrArrayUnavailable) {
					t.Fatalf("write %s with two dm members failed err=%v, want ErrArrayUnavailable", key, err)
				}
				text := strings.ToLower(err.Error())
				if !errors.Is(err, syscall.EIO) && !strings.Contains(text, "input/output error") && !strings.Contains(text, "read-only file system") {
					t.Fatalf("write %s did not surface a real device error: %v", key, err)
				}
			}
			var wg sync.WaitGroup
			independentPayloads := make(map[string][]byte)
			for _, key := range independentWriteKeys {
				payload := arrayRebuildPayload(key, 3072)
				independentPayloads[key] = payload
				wg.Add(1)
				go func(key string, payload []byte) {
					defer wg.Done()
					if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
						t.Errorf("independent write %s: %v", key, err)
					}
				}(key, payload)
			}
			wg.Wait()
			for _, key := range independentWriteKeys {
				got, err := readArrayPayload(ctx, a, key)
				if err != nil {
					t.Fatalf("independent write %s did not read back during two-device fault: %v", key, err)
				}
				if !bytes.Equal(got, independentPayloads[key]) {
					t.Fatalf("independent write %s payload differs during two-device fault", key)
				}
			}

			// A second rebuild attempt while both devices are EIO must never
			// complete. It may fail in inventory or at the retained cursor.
			secondAttempt, secondErr := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
			if secondErr == nil {
				t.Fatalf("rebuild wrongly completed while two dm members were EIO: %+v", secondAttempt)
			}
			if secondAttempt.State != arrayRebuildFailed || secondAttempt.Failed == 0 {
				t.Fatalf("second rebuild attempt did not persist failure: %+v", secondAttempt)
			}
			afterSecondAttempt, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatal(err)
			}
			if afterSecondAttempt.State != arrayRebuildFailed || afterSecondAttempt.Processed >= afterSecondAttempt.Total {
				t.Fatalf("second rebuild attempt did not retain a resumable failed cut: %+v", afterSecondAttempt)
			}
			t.Logf("second-fault rebuild attempt: state=%s cursor=%q processed=%d/%d failed=%d err=%v", afterSecondAttempt.State, afterSecondAttempt.Cursor, afterSecondAttempt.Processed, afterSecondAttempt.Total, afterSecondAttempt.Failed, secondErr)

			faulty0.recover(t)
			faulty1.recover(t)
			// The failed keys must not have published a record anywhere.
			for _, key := range failedKeys {
				for i := range locals {
					if _, err := locals[i].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("failed write %s left a record on member %d: %v", key, i, err)
					}
				}
			}

			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, Workers: 1})
			if err != nil {
				t.Fatalf("resume rebuild after restoring both dm members: %v status=%+v", err, resumed)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 {
				t.Fatalf("resumed rebuild did not converge: %+v", resumed)
			}
			if resumed.Processed != resumed.Total {
				t.Fatalf("resumed rebuild processed=%d total=%d", resumed.Processed, resumed.Total)
			}
			t.Logf("resumed same sidecar: state=%s processed=%d/%d repaired=%d", resumed.State, resumed.Processed, resumed.Total, resumed.Repaired)

			allPayloads := make(map[string][]byte, len(seeded)+len(window)+len(independentPayloads))
			for key, payload := range seeded {
				allPayloads[key] = payload
			}
			for key, payload := range window {
				allPayloads[key] = payload
			}
			for key, payload := range independentPayloads {
				allPayloads[key] = payload
			}
			for key, payload := range allPayloads {
				got := readArray(t, a, key)
				if !bytes.Equal(got, payload) {
					t.Fatalf("post-convergence readback %s differs", key)
				}
				verifyArrayRebuildParts(t, a, key)
				assertDMTwoFaultRecordCopies(t, a, locals, key)
			}
			for _, key := range failedKeys {
				if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("failed write %s became readable after convergence: %v", key, err)
				}
			}
			// The fixture's failure and independent groups were verified before
			// the fault window; no layout group may silently disappear.

			reopenedOptions := ArrayOptions{ID: options.ID, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: filepath.Join(root, "tmp-reopen"), Parallel: c.n}
			if err := os.MkdirAll(reopenedOptions.TempDir, 0o700); err != nil {
				t.Fatal(err)
			}
			for i := range directories {
				local, err := NewLocal(directories[i])
				if err != nil {
					t.Fatalf("reopen member %d: %v", i, err)
				}
				reopenedOptions.Members = append(reopenedOptions.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			reopened, err := NewArray(ctx, reopenedOptions)
			if err != nil {
				t.Fatalf("reopen array: %v", err)
			}
			for key, payload := range allPayloads {
				got := readArray(t, reopened, key)
				if !bytes.Equal(got, payload) {
					t.Fatalf("reopened readback %s differs", key)
				}
			}
		})
	}
}

func seedDMTwoFaultObjects(t *testing.T, a *Array, failureMembers, independentMembers []int) ([]string, map[string][]byte) {
	t.Helper()
	ctx := context.Background()
	seed := make(map[string][]byte)
	keys := make([]string, 0, 18)
	failureCount, independentCount := 0, 0
	for i := 0; len(keys) < 18 || failureCount < 3 || (independentMembers != nil && independentCount < 3); i++ {
		key := fmt.Sprintf("chunks/dm2-seed-%03d", i)
		payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 5}[i%4])
		if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
			t.Fatalf("seed %s: %v", key, err)
		}
		seed[key] = payload
		keys = append(keys, key)
		indices := a.members(key)
		if containsAllMembers(indices, failureMembers...) {
			failureCount++
		}
		if independentMembers != nil && containsAllMembers(indices, independentMembers...) {
			independentCount++
		}
	}
	return keys, seed
}

func dmTwoFaultGroups(t *testing.T, a *Array, keys []string, failureMembers, independentMembers []int) (failure, independent []string) {
	t.Helper()
	for _, key := range keys {
		indices := a.members(key)
		if containsAllMembers(indices, failureMembers...) {
			failure = append(failure, key)
		}
		if independentMembers != nil && containsAllMembers(indices, independentMembers...) {
			independent = append(independent, key)
		}
	}
	return failure, independent
}

func containsAllMembers(indices []int, want ...int) bool {
	if len(indices) != len(want) {
		return false
	}
	for _, w := range want {
		found := false
		for _, index := range indices {
			if index == w {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func keysWithMembers(t *testing.T, a *Array, prefix string, count int, want ...int) []string {
	t.Helper()
	keys := make([]string, 0, count)
	for i := 0; len(keys) < count; i++ {
		key := fmt.Sprintf("%s%03d", prefix, i)
		if containsAllMembers(a.members(key), want...) {
			keys = append(keys, key)
		}
		if i > 100000 {
			t.Fatalf("could not find %d keys selecting members %v", count, want)
		}
	}
	return keys
}

func assertDMTwoFaultRecordCopies(t *testing.T, a *Array, locals []*Local, key string) {
	t.Helper()
	var want []byte
	for _, index := range a.members(key) {
		r, err := locals[index].Get(context.Background(), arrayRecordKey(key))
		if err != nil {
			t.Fatalf("member %d lacks commit record for %s: %v", index, key, err)
		}
		got, readErr := io.ReadAll(r)
		closeErr := r.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("member %d record read for %s: read=%v close=%v", index, key, readErr, closeErr)
		}
		if want == nil {
			want = got
			continue
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("member %d commit record for %s differs", index, key)
		}
	}
}
