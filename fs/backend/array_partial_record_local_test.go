package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
)

// arrayRecordFaultMember fails only immutable commit-record publication on one
// selected member. Parts already stored by every member remain intact, so this
// exercises the window where the primary record exists but redundancy does not.
type arrayRecordFaultMember struct {
	*Local
	index int
	fail  *atomic.Int32
}

func (m *arrayRecordFaultMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if int(m.fail.Load()) == m.index && strings.Contains(key, "/objects/") {
		return fmt.Errorf("injected member record EIO: %w", syscall.EIO)
	}
	return m.Local.PutImmutable(ctx, key, r, size)
}

// TestArrayPartialRecordReplicationConvergesOnRealLocal publishes all parts on
// real Local members, then fails one member's commit record before PutImmutable
// can acknowledge. Stat must stay unavailable while the missing replica cannot
// be repaired; once the fault clears the next Stat must replicate the same
// record to every selected member, and a reopen plus an identical retry must
// succeed without rewriting the object.
func TestArrayPartialRecordReplicationConvergesOnRealLocal(t *testing.T) {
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
			fail := &atomic.Int32{}
			fail.Store(-1)
			options := ArrayOptions{ID: "partial-record-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayRecordFaultMember, c.n)
			for i := 0; i < c.n; i++ {
				local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayRecordFaultMember{Local: local, index: i, fail: fail}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			const key = "chunks/partial-record"
			indices := a.members(key)
			if len(indices) < 2 {
				t.Fatalf("layout %s selected %d members; need a record replica sibling", c.level, len(indices))
			}
			payload := bytes.Repeat([]byte("record replication on real Local members\n"), 3000)
			fail.Store(int32(indices[len(indices)-1]))
			err = a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload)))
			if !errors.Is(err, ErrArrayUnavailable) || !errors.Is(err, syscall.EIO) {
				t.Fatalf("partial record publish err=%v, want ErrArrayUnavailable wrapping EIO", err)
			}
			missing := indices[len(indices)-1]
			if _, err := members[missing].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("failed member %d exposes a commit record: %v", missing, err)
			}
			published := 0
			for _, index := range indices {
				if index == missing {
					continue
				}
				if _, err := members[index].Stat(ctx, arrayRecordKey(key)); err == nil {
					published++
				}
			}
			if published == 0 {
				t.Fatal("no sibling member published the commit record")
			}
			// The object is fully written but not fully redundant. Stat must not
			// acknowledge a durable write until the record replica exists again.
			if _, err := a.Stat(ctx, key); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("partial record accepted by Stat: %v", err)
			}
			fail.Store(-1)
			if _, err := a.Stat(ctx, key); err != nil {
				t.Fatalf("Stat failed to converge the partial record: %v", err)
			}
			var want []byte
			for _, index := range indices {
				r, err := members[index].Get(ctx, arrayRecordKey(key))
				if err != nil {
					t.Fatalf("member %d lacks the converged record: %v", index, err)
				}
				got, readErr := io.ReadAll(r)
				closeErr := r.Close()
				if readErr != nil || closeErr != nil {
					t.Fatalf("member %d record read: read=%v close=%v", index, readErr, closeErr)
				}
				if want == nil {
					want = got
				} else if !bytes.Equal(got, want) {
					t.Fatalf("member %d converged record differs", index)
				}
			}
			if got := readArray(t, a, key); !bytes.Equal(got, payload) {
				t.Fatal("partial record readback differs")
			}
			// The object is already committed once a record replica exists, so an
			// identical immutable retry is rejected as ErrExists rather than
			// silently rewriting it. Callers must reconcile an ambiguous write by
			// Stat/readback instead of assuming a failed Put means absent data.
			if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); !errors.Is(err, ErrExists) {
				t.Fatalf("identical immutable retry err=%v, want ErrExists", err)
			}
			reopened, err := NewArray(ctx, a.options)
			if err != nil {
				t.Fatal(err)
			}
			if got := readArray(t, reopened, key); !bytes.Equal(got, payload) {
				t.Fatal("reopened array readback differs")
			}
			if _, err := reopened.Stat(ctx, key); err != nil {
				t.Fatalf("reopened Stat: %v", err)
			}
			assertNoTemporaryFiles(t, options.TempDir)
		})
	}
}
