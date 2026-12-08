package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// TestArrayConcurrentDegradedReadsDuringRebuild keeps concurrent full-object
// readers running while a real Local array rebuilds a replaced member. RAID5
// and EC(k=4,m=2) both read degraded while the replacement is only partially
// repaired; EC retains one of its two tolerated losses, leaving margin for the
// scan itself. Every read must return the seeded bytes; after the rebuild Stat
// and readback must return to the full-redundancy view.
func TestArrayConcurrentDegradedReadsDuringRebuild(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level         string
		n, k, m, lost int
	}{
		{"raid5", 4, 0, 0, 1},
		{"ec", 6, 4, 2, 1},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root := t.TempDir()
			options := ArrayOptions{ID: "rebuild-reads-" + c.level, Level: c.level, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			directories := make([]string, c.n)
			locals := make([]*Local, c.n)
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
			keys := make([]string, 0, 12)
			for i := 0; i < 12; i++ {
				key := fmt.Sprintf("chunks/rebuild-read-%02d", i)
				payload := arrayRebuildPayload(key, []int{31, 1024, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
				keys = append(keys, key)
			}
			// Member 0 becomes an empty replacement; reads below run while that
			// member is still only partially repaired.
			if err := os.Rename(directories[0], directories[0]+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directories[0], 0o755); err != nil {
				t.Fatal(err)
			}
			entered := make(chan struct{})
			release := make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			arrayRebuildStepHook = func(string) error {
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
				select {
				case done := <-rebuildDone:
					t.Fatalf("rebuild stopped before initializing the replacement member: status=%+v err=%v", done.status, done.err)
				default:
					t.Fatal("rebuild did not initialize the replacement member")
				}
			}
			const readers, rounds = 16, 6
			latencies := make([]time.Duration, 0, readers*rounds*len(keys))
			var latencyMu sync.Mutex
			var wg sync.WaitGroup
			errs := make(chan error, readers)
			for r := 0; r < readers; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < rounds; i++ {
						for _, key := range keys {
							started := time.Now()
							got, err := readArrayPayload(ctx, a, key)
							elapsed := time.Since(started)
							if err != nil {
								errs <- fmt.Errorf("degraded read %s during rebuild: %w", key, err)
								return
							}
							if !bytes.Equal(got, seeded[key]) {
								errs <- fmt.Errorf("degraded read %s payload differs: got=%d want=%d", key, len(got), len(seeded[key]))
								return
							}
							latencyMu.Lock()
							latencies = append(latencies, elapsed)
							latencyMu.Unlock()
						}
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			releaseOnce.Do(func() { close(release) })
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
			sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
			p50 := latencies[(len(latencies)-1)/2]
			p99 := latencies[len(latencies)-1-(len(latencies)-1)/100]
			t.Logf("degraded reads during rebuild: %d reads, p50=%s p99=%s", len(latencies), p50, p99)

			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("post-rebuild %s readback differs", key)
				}
				if _, err := a.Stat(ctx, key); err != nil {
					t.Fatalf("post-rebuild %s Stat: %v", key, err)
				}
			}
			reopened, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			for key, payload := range seeded {
				if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
					t.Fatalf("reopened %s readback differs", key)
				}
			}
		})
	}
}

// TestArrayECRebuildFailsClosedWhileSecondMemberMissing records a real policy
// boundary: EC(k=4,m=2) reads continue with two missing members, but the
// rebuild itself stops at the first object whose path is unreadable on the
// detached member instead of skipping it. The run must fail closed with a
// resumable cursor; after the member is restored the same state directory must
// complete and every object must read back.
func TestArrayECRebuildFailsClosedWhileSecondMemberMissing(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	options := ArrayOptions{ID: "ec-rebuild-second-loss", Level: "ec", DataShards: 4, ParityShards: 2, TempDir: t.TempDir(), Parallel: 6}
	directories := make([]string, 6)
	locals := make([]*Local, 6)
	for i := range directories {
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
		key := fmt.Sprintf("chunks/ec-second-loss-%02d", i)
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
		if _, err := locals[0].Stat(ctx, arrayPrefix+"superblock"); err == nil {
			pausedOnce.Do(func() { close(paused) })
			<-release
		}
		return nil
	}
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	defer func() { arrayRebuildStepHook = nil }()

	stateDirectory := filepath.Join(root, "rebuild-state")
	type result struct {
		status ArrayRebuildStatus
		err    error
	}
	firstDone := make(chan result, 1)
	go func() {
		status, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
		firstDone <- result{status: status, err: err}
	}()
	select {
	case <-paused:
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild did not initialize the replacement superblock")
	}
	if err := os.Rename(directories[1], directories[1]+".detached"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(directories[1], []byte("detached member\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	releaseOnce.Do(func() { close(release) })
	var failed result
	select {
	case failed = <-firstDone:
	case <-time.After(30 * time.Second):
		t.Fatal("rebuild with a second missing EC member did not stop")
	}
	if !errors.Is(failed.err, ErrArrayUnavailable) {
		t.Fatalf("rebuild with second EC member missing err=%v, want ErrArrayUnavailable", failed.err)
	}
	if failed.status.State != arrayRebuildFailed || failed.status.Cursor == "" || failed.status.Processed == failed.status.Total {
		t.Fatalf("failed EC rebuild lost its resumable position: %+v", failed.status)
	}
	if err := os.Remove(directories[1]); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(directories[1]+".detached", directories[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory}); err != nil {
		t.Fatalf("resumed EC rebuild: %v", err)
	}
	for key, payload := range seeded {
		if got := readArray(t, a, key); !bytes.Equal(got, payload) {
			t.Fatalf("post-resume %s readback differs", key)
		}
		if _, err := a.Stat(ctx, key); err != nil {
			t.Fatalf("post-resume %s Stat: %v", key, err)
		}
	}
}
