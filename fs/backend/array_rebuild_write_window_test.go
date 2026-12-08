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

// TestArrayRealLocalWritesDuringRebuild keeps writing through the whole
// background-rebuild window on real Local member directories. The replacement
// member is empty when the rebuild starts; its first repaired object creates
// the superblock. The test pauses before the second object, then starts four
// writers that write distinct new keys (both selecting and independent of the
// replacement member) while the rebuild is still running. Every write must
// succeed only after the replacement is usable, every success must read back,
// and the completed rebuild must preserve every seeded and concurrent object.
func TestArrayRealLocalWritesDuringRebuild(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root := t.TempDir()
			options := ArrayOptions{ID: "rebuild-writes-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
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
			for i := 0; i < 12; i++ {
				key := fmt.Sprintf("chunks/seed-%02d", i)
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}
			// Keep the populated original as evidence, then install an empty
			// replacement at the configured member path.
			if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directories[0], 0o755); err != nil {
				t.Fatal(err)
			}

			selected, independent := rebuildWriteKeys(a)
			if len(selected) == 0 {
				t.Fatal("fixture could not find a key selecting the replacement member")
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			steps := 0
			arrayRebuildStepHook = func(string) error {
				steps++
				// A repair initializes the replacement superblock only when the
				// repaired key selects it. Wait until a completed repair did so,
				// then pause a later step and let writers overlap the remaining
				// rebuild work.
				if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err == nil {
					enteredOnce.Do(func() { close(entered) })
					<-release
				}
				return nil
			}
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			defer func() { arrayRebuildStepHook = nil }()

			rebuildDone := make(chan struct {
				status ArrayRebuildStatus
				err    error
			}, 1)
			go func() {
				status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: filepath.Join(root, "rebuild-state")})
				rebuildDone <- struct {
					status ArrayRebuildStatus
					err    error
				}{status, err}
			}()
			select {
			case <-entered:
			case <-time.After(30 * time.Second):
				t.Fatal("rebuild did not reach its second object")
			}

			type writeJob struct {
				key     string
				payload []byte
			}
			jobs := make([]writeJob, 0, len(selected)+len(independent))
			seen := make(map[string]bool, len(selected)+len(independent))
			for _, key := range append(append([]string{}, selected...), independent...) {
				if seen[key] {
					t.Fatalf("duplicate concurrent key %q", key)
				}
				seen[key] = true
				payload := append([]byte("concurrent rebuild write: "+key+"\n"), bytes.Repeat([]byte(key), 137)...)
				jobs = append(jobs, writeJob{key, payload})
			}
			var wg sync.WaitGroup
			var mu sync.Mutex
			var failures []error
			for worker := 0; worker < 4; worker++ {
				wg.Add(1)
				go func(worker int) {
					defer wg.Done()
					for i := worker; i < len(jobs); i += 4 {
						job := jobs[i]
						if err := a.Put(ctx, job.key, bytes.NewReader(job.payload), int64(len(job.payload))); err != nil {
							mu.Lock()
							failures = append(failures, fmt.Errorf("%s: %w", job.key, err))
							mu.Unlock()
						}
					}
				}(worker)
			}
			releaseOnce.Do(func() { close(release) })
			wg.Wait()
			select {
			case done := <-rebuildDone:
				if done.err != nil {
					t.Fatalf("rebuild: %v", done.err)
				}
				if done.status.State != arrayRebuildComplete || done.status.Failed != 0 || done.status.Repaired == 0 {
					t.Fatalf("unexpected rebuild status: %+v", done.status)
				}
			case <-time.After(60 * time.Second):
				t.Fatal("rebuild did not finish")
			}
			if len(failures) != 0 {
				t.Fatalf("writes during real Local rebuild failed: %v", errors.Join(failures...))
			}
			if err := a.checkMember(ctx, 0); err != nil {
				t.Fatalf("replacement member superblock missing after rebuild: %v", err)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs", key)
				}
			}
			for _, job := range jobs {
				if got := readArray(t, a, job.key); !bytes.Equal(got, job.payload) {
					t.Fatalf("concurrent %s readback differs", job.key)
				}
			}
			reopened, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			for key, payload := range seeded {
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatalf("reopened seeded %s readback differs", key)
				}
			}
			for _, job := range jobs {
				if got := readArray(t, reopened, job.key); !bytes.Equal(got, job.payload) {
					t.Fatalf("reopened concurrent %s readback differs", job.key)
				}
			}
		})
	}
}

// rebuildWriteKeys returns distinct new keys whose selected member set does and
// does not include member 0. Some layouts replicate to every member, so the
// independent set may legitimately be empty.
func rebuildWriteKeys(a *Array) (selected, independent []string) {
	for i := 0; i < 4096 && (len(selected) < 6 || len(independent) < 6); i++ {
		key := fmt.Sprintf("chunks/concurrent-%04d", i)
		usesReplacement := false
		for _, index := range a.members(key) {
			usesReplacement = usesReplacement || index == 0
		}
		if usesReplacement {
			if len(selected) < 6 {
				selected = append(selected, key)
			}
		} else if len(independent) < 6 {
			independent = append(independent, key)
		}
	}
	return selected, independent
}
