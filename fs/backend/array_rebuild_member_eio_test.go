package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// arrayRebuildFaultMember injects a real EIO shape into one Local member while
// the background rebuild is running. The fault covers every read and write the
// array can issue against that member; embedding Local keeps all remaining
// behavior identical to the production member.
type arrayRebuildFaultMember struct {
	*Local
	failIO atomic.Bool
}

func (m *arrayRebuildFaultMember) injected() error {
	if m.failIO.Load() {
		return fmt.Errorf("injected rebuild-window member EIO: %w", syscall.EIO)
	}
	return nil
}

func (m *arrayRebuildFaultMember) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(); err != nil {
		return err
	}
	return m.Local.Put(ctx, key, r, size)
}

func (m *arrayRebuildFaultMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(); err != nil {
		return err
	}
	return m.Local.PutImmutable(ctx, key, r, size)
}

func (m *arrayRebuildFaultMember) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if err := m.injected(); err != nil {
		return nil, err
	}
	return m.Local.Get(ctx, key)
}

func (m *arrayRebuildFaultMember) Stat(ctx context.Context, key string) (Object, error) {
	if err := m.injected(); err != nil {
		return Object{}, err
	}
	return m.Local.Stat(ctx, key)
}

func (m *arrayRebuildFaultMember) Delete(ctx context.Context, key string) error {
	if err := m.injected(); err != nil {
		return err
	}
	return m.Local.Delete(ctx, key)
}

func (m *arrayRebuildFaultMember) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := m.injected(); err != nil {
		return nil, err
	}
	return m.Local.List(ctx, prefix)
}

// TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes starts a real
// background rebuild against an empty replacement member, lets the first
// repaired object initialize its superblock, then turns the replacement member
// into a hard EIO member. The run must stop with a persisted failed state and a
// definite EIO rather than skipping the object or reporting completion.
// Committed data must still read back while the member is down, every
// overlapping write must either fail with ErrArrayUnavailable+EIO or succeed
// and read back, and after the fault clears the same state directory must
// resume and converge. This is injected same-host fault evidence, not physical
// hot-swap, torn-write, cross-host or power-loss qualification.
func TestArrayRebuildUndeclaredMemberEIOFailsClosedAndResumes(t *testing.T) {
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
			options := ArrayOptions{ID: "rebuild-eio-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayRebuildFaultMember, c.n)
			directories := make([]string, c.n)
			for i := 0; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
				local, err := NewLocal(directories[i])
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayRebuildFaultMember{Local: local}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			seeded := make(map[string][]byte)
			for i := 0; i < 12; i++ {
				key := fmt.Sprintf("chunks/eio-seed-%02d", i)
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
			stateDirectory := filepath.Join(root, "rebuild-state")
			entered := make(chan struct{})
			var enteredOnce atomic.Bool
			arrayRebuildStepHook = func(string) error {
				if _, err := members[0].Local.Stat(ctx, arrayPrefix+"superblock"); err == nil {
					if enteredOnce.CompareAndSwap(false, true) {
						members[0].failIO.Store(true)
						close(entered)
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
				t.Fatal("rebuild never initialized the replacement member")
			}
			var down rebuildResult
			select {
			case down = <-first:
			case <-time.After(60 * time.Second):
				t.Fatal("rebuild did not stop after the injected member EIO")
			}
			if down.err == nil {
				t.Fatalf("rebuild reported success while the replacement member returned EIO: %+v", down.status)
			}
			if !errors.Is(down.err, syscall.EIO) {
				t.Fatalf("rebuild error %v does not carry the injected EIO", down.err)
			}
			if down.status.State != arrayRebuildFailed || down.status.Failed != 1 || !strings.Contains(down.status.LastError, "injected") {
				t.Fatalf("rebuild did not persist a failed state: %+v", down.status)
			}
			// An undeclared EIO may not be skipped as a pending repair.
			if len(down.status.UnavailableMembers) != 0 || len(down.status.PendingRepairs) != 0 {
				t.Fatalf("undeclared EIO was recorded as a tolerated repair: %+v", down.status)
			}
			// Committed objects stay readable: the replacement member is one loss.
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs while the member is EIO", key)
				}
			}
			selected, independent := rebuildWriteKeys(a)
			if len(selected) == 0 {
				t.Fatal("fixture found no key selecting the EIO replacement member")
			}
			var succeeded []string
			var definiteFailure bool
			for _, key := range append(append([]string{}, selected...), independent...) {
				payload := append([]byte("rebuild EIO overlapping write: "+key+"\n"), bytes.Repeat([]byte(key), 131)...)
				err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload)))
				if err == nil {
					succeeded = append(succeeded, key)
					continue
				}
				if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, syscall.EIO) {
					t.Fatalf("overlapping write %s failed with %v, want ErrArrayUnavailable+EIO", key, err)
				}
				definiteFailure = true
			}
			if !definiteFailure {
				t.Fatal("no overlapping write failed closed while the selected member returned EIO")
			}
			for _, key := range succeeded {
				payload := append([]byte("rebuild EIO overlapping write: "+key+"\n"), bytes.Repeat([]byte(key), 131)...)
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("successful overlapping %s readback differs", key)
				}
			}

			// Clearing the fault must let the same state directory resume and
			// converge without inventing skipped repairs.
			members[0].failIO.Store(false)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatalf("resumed rebuild: %v", err)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 || len(resumed.UnavailableMembers) != 0 {
				t.Fatalf("resumed rebuild did not converge: %+v", resumed)
			}
			if err := a.checkMember(ctx, 0); err != nil {
				t.Fatalf("replacement member superblock missing after resume: %v", err)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs after resume", key)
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
