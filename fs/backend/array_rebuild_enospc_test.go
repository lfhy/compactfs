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
)

// arrayRebuildENOSPCMember injects a full-filesystem failure only into the
// replacement member's part publication. Rebuild reads the surviving members
// and reconstructs a part for the replacement; ENOSPC must keep the rebuild
// failed without a cursor advance or a visible commit record. Clearing the
// fault and resuming the same state directory must converge and read back.
type arrayRebuildENOSPCFault struct {
	target int
	fail   atomic.Bool
	failed atomic.Bool
}

type arrayRebuildENOSPCMember struct {
	*Local
	index int
	fault *arrayRebuildENOSPCFault
}

func (m *arrayRebuildENOSPCMember) injected(key string) error {
	if m.index != m.fault.target || !m.fault.fail.Load() || !strings.HasPrefix(key, arrayPrefix+"parts/") {
		return nil
	}
	m.fault.failed.Store(true)
	return fmt.Errorf("injected rebuild part ENOSPC: %w", syscall.ENOSPC)
}

func (m *arrayRebuildENOSPCMember) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(key); err != nil {
		return err
	}
	return m.Local.Put(ctx, key, r, size)
}

func (m *arrayRebuildENOSPCMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(key); err != nil {
		return err
	}
	return m.Local.PutImmutable(ctx, key, r, size)
}

// TestArrayRebuildENOSPCPartFailsClosedAndResumes replaces one real Local
// member, starts a background rebuild, and makes the replacement's part write
// fail with ENOSPC for every repaired key. The surviving members and the
// rebuild state must remain readable, no cursor may advance and no commit
// record may become visible for the failed key. After clearing the fault the
// same sidecar must reach complete with byte-identical readback.
//
// This is deterministic same-host Local injection. It is not a physical full
// disk, hot-swap, torn-write, cross-host or power-loss qualification.
func TestArrayRebuildENOSPCPartFailsClosedAndResumes(t *testing.T) {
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
			fault := &arrayRebuildENOSPCFault{target: 0}
			options := ArrayOptions{ID: "rebuild-enospc-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayRebuildENOSPCMember, c.n)
			directories := make([]string, c.n)
			for i := 0; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
				local, err := NewLocal(directories[i])
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayRebuildENOSPCMember{Local: local, index: i, fault: fault}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			seeded := make(map[string][]byte)
			for i := 0; len(seeded) < 8; i++ {
				key := fmt.Sprintf("chunks/rebuild-enospc-%02d", i)
				if !arrayContainsMember(a.members(key), fault.target) {
					continue
				}
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}

			if err := os.Rename(directories[fault.target], directories[fault.target]+".replaced"); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directories[fault.target], 0o755); err != nil {
				t.Fatal(err)
			}
			stateDirectory := filepath.Join(root, "rebuild-state")
			fault.fail.Store(true)

			first, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err == nil {
				t.Fatalf("rebuild reported success with injected part ENOSPC: %+v", first)
			}
			if !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("rebuild error=%v, want injected ENOSPC", err)
			}
			if !fault.failed.Load() {
				t.Fatal("injected part ENOSPC was not reached")
			}
			if first.State != arrayRebuildFailed || first.Failed != 1 || !strings.Contains(first.LastError, "injected") {
				t.Fatalf("rebuild did not persist a failed state: %+v", first)
			}
			if first.Cursor != "" || first.Processed != 0 {
				t.Fatalf("failed rebuild advanced its durable cursor: %+v", first)
			}
			status, err := a.ReadRebuildStatus(ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatal(err)
			}
			if status.State != arrayRebuildFailed || status.Failed != 1 || status.Cursor != first.Cursor {
				t.Fatalf("persisted rebuild state differs: first=%+v status=%+v", first, status)
			}
			failedKey := strings.TrimSuffix(strings.SplitN(first.LastError, ":", 2)[0], " ")
			if failedKey == "" {
				t.Fatalf("failed rebuild has no key in LastError: %+v", first)
			}
			if _, err := members[fault.target].Stat(ctx, arrayRecordKey(failedKey)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("replacement exposes a commit record despite ENOSPC: %v", err)
			}
			if _, err := a.Stat(ctx, failedKey); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("partial rebuild was accepted while ENOSPC is active: %v", err)
			}
			t.Logf("first rebuild failed at %q with cursor=%q processed=%d; replacement record absent", failedKey, first.Cursor, first.Processed)

			fault.fail.Store(false)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatalf("resumed rebuild: %v", err)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 {
				t.Fatalf("resumed rebuild did not converge: %+v", resumed)
			}
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs", key)
				}
			}
			if err := a.checkMember(ctx, fault.target); err != nil {
				t.Fatalf("replacement member superblock missing after resume: %v", err)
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
			assertNoTemporaryFiles(t, options.TempDir)
			t.Logf("resumed rebuild complete: total=%d processed=%d repaired=%d failed=%d", resumed.Total, resumed.Processed, resumed.Repaired, resumed.Failed)
		})
	}
}
