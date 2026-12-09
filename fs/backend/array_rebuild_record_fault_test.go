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

// arrayRebuildRecordFault replaces only a selected member's commit-record
// writes. Parts and superblocks still reach the real Local tree, so the fault
// exercises a record-replication failure during a background rebuild rather
// than the earlier part-upload or member-read failure windows.
type arrayRebuildRecordFault struct {
	target int
	fail   atomic.Bool
	failed atomic.Bool
}

type arrayRebuildRecordFaultMember struct {
	*Local
	index int
	fault *arrayRebuildRecordFault
}

func (m *arrayRebuildRecordFaultMember) injected(key string) error {
	if m.index != m.fault.target || !m.fault.fail.Load() || !strings.HasPrefix(key, arrayPrefix+"objects/") {
		return nil
	}
	m.fault.failed.Store(true)
	return fmt.Errorf("injected rebuild commit-record EIO: %w", syscall.EIO)
}

func (m *arrayRebuildRecordFaultMember) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(key); err != nil {
		return err
	}
	return m.Local.Put(ctx, key, r, size)
}

func (m *arrayRebuildRecordFaultMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if err := m.injected(key); err != nil {
		return err
	}
	return m.Local.PutImmutable(ctx, key, r, size)
}

// TestArrayRebuildCommitRecordFaultFailsClosedAndResumes replaces one real
// Local member, starts a background rebuild, and fails only that replacement's
// commit-record publication for the first repaired key. The replacement's
// superblock and parts are already durable and the sibling members may publish
// the identical record, but the rebuild must not report success or advance its
// durable cursor. Clearing the fault and resuming the same state directory must
// converge every live record and tombstone and read every payload back.
//
// This is deterministic same-host Local injection. It is not physical EIO,
// hot-swap, torn-write, cross-host or power-loss qualification.
func TestArrayRebuildCommitRecordFaultFailsClosedAndResumes(t *testing.T) {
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
			fault := &arrayRebuildRecordFault{target: 0}
			options := ArrayOptions{ID: "rebuild-record-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayRebuildRecordFaultMember, c.n)
			directories := make([]string, c.n)
			for i := 0; i < c.n; i++ {
				directories[i] = filepath.Join(root, fmt.Sprintf("member-%d", i))
				local, err := NewLocal(directories[i])
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayRebuildRecordFaultMember{Local: local, index: i, fault: fault}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			// Keep every seeded key in a stripe that selects the replacement;
			// otherwise raid10 could finish unrelated keys before the injected
			// failure and still advance the cursor.
			seeded := make(map[string][]byte)
			for i := 0; len(seeded) < 8; i++ {
				key := fmt.Sprintf("chunks/rebuild-record-%02d", i)
				if !arrayContainsMember(a.members(key), fault.target) {
					continue
				}
				payload := arrayRebuildPayload(key, []int{0, 1, 4097, 64<<10 + 3}[i%4])
				if err := a.Put(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed %s: %v", key, err)
				}
				seeded[key] = payload
			}
			tombstoneKey := ""
			for i := 0; tombstoneKey == ""; i++ {
				candidate := fmt.Sprintf("chunks/rebuild-record-tombstone-%02d", i)
				if !arrayContainsMember(a.members(candidate), fault.target) {
					continue
				}
				payload := arrayRebuildPayload(candidate, 257)
				if err := a.Put(ctx, candidate, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("seed tombstone %s: %v", candidate, err)
				}
				if err := a.Delete(ctx, candidate); err != nil {
					t.Fatalf("delete tombstone %s: %v", candidate, err)
				}
				tombstoneKey = candidate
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
				t.Fatalf("rebuild reported success with an injected commit-record failure: %+v", first)
			}
			if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, syscall.EIO) {
				t.Fatalf("rebuild error=%v, want ErrArrayUnavailable wrapping EIO", err)
			}
			if !fault.failed.Load() {
				t.Fatal("injected commit-record failure was not reached")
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

			// The replacement has no commit record for the failed key while the
			// remaining members may already hold the identical record. The
			// array must stay unavailable until that replica converges.
			failedKey := strings.TrimSuffix(strings.SplitN(first.LastError, ":", 2)[0], " ")
			if failedKey == "" {
				t.Fatalf("failed rebuild has no key in LastError: %+v", first)
			}
			if _, err := members[fault.target].Stat(ctx, arrayRecordKey(failedKey)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("replacement member exposes a commit record for %q: %v", failedKey, err)
			}
			published := false
			for _, index := range a.members(failedKey) {
				if index == fault.target {
					continue
				}
				if _, err := members[index].Stat(ctx, arrayRecordKey(failedKey)); err == nil {
					published = true
				}
			}
			if !published {
				t.Fatalf("no sibling member published the commit record for %q", failedKey)
			}
			t.Logf("first rebuild failed at %q with cursor=%q processed=%d; sibling record exists but replacement record is missing", failedKey, first.Cursor, first.Processed)
			if _, err := a.Stat(ctx, failedKey); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("partial commit record was accepted while the fault is active: %v", err)
			}

			fault.fail.Store(false)
			resumed, err := a.RunRebuild(ctx, ArrayRebuildOptions{StateDirectory: stateDirectory})
			if err != nil {
				t.Fatalf("resumed rebuild: %v", err)
			}
			if resumed.State != arrayRebuildComplete || resumed.Failed != 0 || len(resumed.PendingRepairs) != 0 {
				t.Fatalf("resumed rebuild did not converge: %+v", resumed)
			}
			t.Logf("resumed rebuild complete: total=%d processed=%d repaired=%d failed=%d", resumed.Total, resumed.Processed, resumed.Repaired, resumed.Failed)
			for key, payload := range seeded {
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatalf("seeded %s readback differs", key)
				}
				assertArrayRecordReplicasEqual(t, members, a.members(key), key)
			}
			if _, err := a.Get(ctx, tombstoneKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("tombstoned %s became visible: %v", tombstoneKey, err)
			}
			assertArrayRecordReplicasEqual(t, members, a.members(tombstoneKey), tombstoneKey)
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
		})
	}
}

func arrayContainsMember(indices []int, member int) bool {
	for _, index := range indices {
		if index == member {
			return true
		}
	}
	return false
}

func assertArrayRecordReplicasEqual(t *testing.T, members []*arrayRebuildRecordFaultMember, indices []int, key string) {
	t.Helper()
	var want []byte
	for _, index := range indices {
		r, err := members[index].Get(context.Background(), arrayRecordKey(key))
		if err != nil {
			t.Fatalf("member %d lacks the commit record for %q: %v", index, key, err)
		}
		got, readErr := io.ReadAll(r)
		closeErr := r.Close()
		if readErr != nil || closeErr != nil {
			t.Fatalf("member %d record read for %q: read=%v close=%v", index, key, readErr, closeErr)
		}
		if want == nil {
			want = got
			continue
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("member %d commit record for %q differs", index, key)
		}
	}
}
