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

// arrayPartUploadFault fails one member's immutable part upload only after all
// sibling members of that stripe have already stored their parts. It therefore
// exercises the window between successful part publication and the primary
// commit-record publish, not the earlier first-access failure.
type arrayPartUploadFault struct {
	width    int
	failAt   atomic.Int32
	failed   atomic.Bool
	siblings atomic.Int32
}

type arrayPartUploadMember struct {
	*Local
	index int
	fault *arrayPartUploadFault
}

func (m *arrayPartUploadMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	part := strings.Contains(key, "/parts/") && !strings.Contains(key, "/locks/")
	if part && int(m.fault.failAt.Load()) == m.index {
		deadline := time.Now().Add(10 * time.Second)
		for m.fault.siblings.Load() < int32(m.fault.width-1) {
			if time.Now().After(deadline) {
				return errors.New("injected member fault timed out waiting for sibling parts")
			}
			time.Sleep(time.Millisecond)
		}
		m.fault.failed.Store(true)
		return fmt.Errorf("injected member part upload EIO: %w", syscall.EIO)
	}
	err := m.Local.PutImmutable(ctx, key, r, size)
	if err == nil && part {
		m.fault.siblings.Add(1)
	}
	return err
}

// TestArrayPartUploadEIOLeavesNoCommitAndRetries stores most shards of a real
// Local-member stripe, then returns EIO from the remaining member before the
// commit record is published. No member may expose a commit record and a plain
// read must stay not-found. Once the injected fault clears, the identical
// PutImmutable is retried over the already-present parts and must succeed with
// byte-identical readback. This complements the device-mapper test, whose fault
// is observed at the member's first write-side access, and the Memory failParts
// test, which does not prove the sibling parts were already durable.
func TestArrayPartUploadEIOLeavesNoCommitAndRetries(t *testing.T) {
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
			fault := &arrayPartUploadFault{width: c.n, failAt: atomic.Int32{}}
			fault.failAt.Store(-1)
			options := ArrayOptions{ID: "partial-upload-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayPartUploadMember, c.n)
			for i := 0; i < c.n; i++ {
				local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayPartUploadMember{Local: local, index: i, fault: fault}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			const key = "chunks/partial-upload"
			indices := a.members(key)
			fault.width = len(indices)
			if fault.width < 2 {
				t.Fatalf("layout %s selected %d members; need siblings for a partial upload", c.level, fault.width)
			}
			fault.failAt.Store(int32(indices[len(indices)-1]))
			payload := bytes.Repeat([]byte("partial upload on real Local members\n"), 3000)
			if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, syscall.EIO) {
				t.Fatalf("write with injected part EIO err=%v, want ErrArrayUnavailable wrapping EIO", err)
			}
			if !fault.failed.Load() {
				t.Fatal("injected member fault was not reached")
			}
			// The failure happens before the primary record publish. Every
			// selected member must still be free of a visible commit record.
			for _, index := range indices {
				if _, err := members[index].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("member %d exposes a commit record after the part failure: %v", index, err)
				}
			}
			if _, err := a.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("partial part upload is visible through Stat: %v", err)
			}
			if _, err := a.Get(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("partial part upload is visible through Get: %v", err)
			}
			// Sibling parts are durable even though no record exists. The retry
			// must validate and reuse them instead of trusting a leftover shard.
			leftover := 0
			for _, index := range indices {
				objects, err := members[index].List(ctx, arrayPrefix+"parts/")
				if err != nil {
					t.Fatal(err)
				}
				for _, object := range objects {
					if !strings.Contains(object.Key, "/locks/") {
						leftover++
					}
				}
			}
			if leftover != len(indices)-1 {
				t.Fatalf("durable sibling parts=%d, want %d", leftover, len(indices)-1)
			}
			fault.failAt.Store(-1)
			if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatalf("retry after clearing the injected EIO: %v", err)
			}
			if got := readArray(t, a, key); !bytes.Equal(got, payload) {
				t.Fatal("retried object readback differs")
			}
			for _, index := range indices {
				if _, err := members[index].Stat(ctx, arrayRecordKey(key)); err != nil {
					t.Fatalf("member %d lacks the retried commit record: %v", index, err)
				}
			}
			reopened, err := NewArray(ctx, a.options)
			if err != nil {
				t.Fatal(err)
			}
			if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
				t.Fatal("reopened array readback differs")
			}
			assertNoTemporaryFiles(t, options.TempDir)
		})
	}
}

func assertNoTemporaryFiles(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("temporary files leaked: %+v", entries)
	}
}
