package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// TestArrayRealLocalOnlineFaultWritesDuringRebuild composes the two previously
// separate rebuild windows on real Local member directories: a replacement
// member is rebuilt while a second member is detached and explicitly declared
// unavailable. raid10 loses the replacement and one member of a different
// mirror group, so writes whose layout excludes the unavailable member must
// still commit and read back, while writes that select it must fail closed
// without publishing a record. ec(k=4,m=2) selects every member for every key
// and can therefore only prove the fail-closed side; its rebuild still finishes
// with pending repairs and converges after the member returns.
//
// The test is injected same-host evidence on real directories. It is not
// physical EIO, hot swap, torn writes, cross-host or power-loss qualification.
func TestArrayRealLocalOnlineFaultWritesDuringRebuild(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid10", 6, 0, 0, 0},
		{"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root := t.TempDir()
			options := ArrayOptions{ID: "rebuild-online-fault-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			locals := make([]*Local, c.n)
			directories := make([]string, c.n)
			for i := 0; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
				local, err := NewLocal(directories[i])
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
				key := fmt.Sprintf("chunks/online-fault-seed-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}
			const replacement, unavailable = 0, 2
			// Install an empty replacement. Member 2 is detached later, once
			// the rebuilder has initialized the replacement superblock.
			if err := os.Rename(directories[replacement], directories[replacement]+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directories[replacement], 0o755); err != nil {
				t.Fatal(err)
			}

			selected, independent := rebuildOnlineFaultKeys(a, unavailable)
			if len(selected) == 0 {
				t.Fatalf("fixture found no key selecting unavailable member %d", unavailable)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			arrayRebuildStepHook = func(string) error {
				if _, err := locals[replacement].Stat(ctx, arrayPrefix+"superblock"); err == nil {
					enteredOnce.Do(func() { close(entered) })
					<-release
				}
				return nil
			}
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			defer func() { arrayRebuildStepHook = nil }()

			stateDirectory := filepath.Join(root, "rebuild-state")
			type rebuildResult struct {
				status ArrayRebuildStatus
				err    error
			}
			rebuildDone := make(chan rebuildResult, 1)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory, UnavailableMembers: []string{"m2"}})
				rebuildDone <- rebuildResult{status, err}
			}()
			select {
			case <-entered:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not initialize the replacement superblock")
			}
			// A regular file keeps the detached member path non-directory so
			// Local cannot silently recreate the tree on the next Put.
			if err := os.Rename(directories[unavailable], directories[unavailable]+".down"); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(directories[unavailable], []byte("detached member\n"), 0o600); err != nil {
				t.Fatal(err)
			}

			type writeJob struct {
				key     string
				payload []byte
			}
			var independentJobs []writeJob
			for _, key := range independent {
				independentJobs = append(independentJobs, writeJob{key, append([]byte("online fault rebuild write: "+key+"\n"), bytes.Repeat([]byte(key), 137)...)})
			}
			for _, key := range selected {
				payload := append([]byte("must fail closed: "+key+"\n"), bytes.Repeat([]byte(key), 91)...)
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err == nil {
					t.Fatalf("%s: write selecting unavailable member %d succeeded", key, unavailable)
				} else if !errors.Is(err, ErrArrayUnavailable) {
					t.Fatalf("%s: write selecting unavailable member %d err=%v, want ErrArrayUnavailable", key, unavailable, err)
				}
				if reader, err := a.Get(ctx, key); err == nil {
					_ = reader.Close()
					t.Fatalf("%s: failed write published a readable record", key)
				} else if !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrArrayUnavailable) {
					t.Fatalf("%s: failed write left an unexpected read error: %v", key, err)
				}
			}
			var wg sync.WaitGroup
			var mu sync.Mutex
			var failures []error
			writeIndependent := func(job writeJob) {
				if err := a.Put(ctx, job.key, bytes.NewReader(job.payload), int64(len(job.payload))); err != nil {
					mu.Lock()
					failures = append(failures, fmt.Errorf("%s: %w", job.key, err))
					mu.Unlock()
				}
			}
			for worker := 0; worker < 4; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := worker; i < len(independentJobs); i += 4 {
						writeIndependent(independentJobs[i])
					}
				}(worker)
			}
			wg.Wait()
			if len(failures) != 0 {
				t.Fatalf("writes independent of the unavailable member failed: %v", failures)
			}
			for _, job := range independentJobs {
				if got := readArray(t, a, job.key); !bytes.Equal(got, job.payload) {
					t.Fatalf("%s: independent write did not read back during the fault", job.key)
				}
			}
			releaseOnce.Do(func() { close(release) })
			var first rebuildResult
			select {
			case first = <-rebuildDone:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not finish after the fault window")
			}
			if first.err != nil {
				t.Fatalf("rebuild with declared unavailable member: %v status=%+v", first.err, first.status)
			}
			if first.status.State != arrayRebuildComplete || first.status.Failed != 0 {
				t.Fatalf("unexpected rebuild status: %+v", first.status)
			}
			if len(first.status.PendingRepairs) == 0 {
				t.Fatal("rebuild recorded no pending repair for the declared unavailable member")
			}
			for _, entry := range first.status.PendingRepairs {
				if len(entry.Members) != 1 || entry.Members[0] != "m2" {
					t.Fatalf("pending repair %s names %v, want [m2]", entry.Key, entry.Members)
				}
			}
			// A seeded object must remain readable with both m0 empty and m2
			// detached: raid10 uses the surviving mirror, EC uses parity.
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("%s: seeded payload differs during the two-member fault", key)
				}
			}

			// Restore the member and converge the pending repairs through the
			// same durable state directory.
			if err := os.Remove(directories[unavailable]); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(directories[unavailable]+".down", directories[unavailable]); err != nil {
				t.Fatal(err)
			}
			status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatalf("converge pending repairs: %v", err)
			}
			if status.State != arrayRebuildComplete || status.Failed != 0 || len(status.PendingRepairs) != 0 {
				t.Fatalf("pending repairs did not converge: %+v", status)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("%s: seeded payload differs after convergence", key)
				}
				verifyArrayRebuildParts(t, a, key)
			}
			for _, job := range independentJobs {
				if got := readArray(t, a, job.key); !bytes.Equal(got, job.payload) {
					t.Fatalf("%s: independent payload differs after convergence", job.key)
				}
				verifyArrayRebuildParts(t, a, job.key)
			}
			for _, key := range selected {
				if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("%s: fail-closed key became readable after convergence: %v", key, err)
				}
			}
			if _, err := locals[unavailable].Stat(ctx, arrayPrefix+"superblock"); err != nil {
				t.Fatalf("restored member superblock: %v", err)
			}

			// Reopen every real Local tree to prove the converged layout is
			// durable rather than a process-cached view.
			reopenedOptions := ArrayOptions{ID: options.ID, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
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
			for key, payload := range seeded {
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatalf("%s: reopened seeded payload differs", key)
				}
			}
			for _, job := range independentJobs {
				if got := readArray(t, reopened, job.key); !bytes.Equal(got, job.payload) {
					t.Fatalf("%s: reopened independent payload differs", job.key)
				}
			}
		})
	}
}

func rebuildOnlineFaultKeys(a *Array, unavailable int) (selected, independent []string) {
	for i := 0; i < 4096 && (len(selected) < 6 || len(independent) < 6); i++ {
		key := fmt.Sprintf("chunks/online-fault-%04d", i)
		uses := false
		for _, index := range a.members(key) {
			uses = uses || index == unavailable
		}
		if uses {
			if len(selected) < 6 {
				selected = append(selected, key)
			}
		} else if len(independent) < 6 {
			independent = append(independent, key)
		}
	}
	return selected, independent
}
