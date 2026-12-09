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

// arraySpaceFaultMember injects a definite out-of-space failure on one member's
// part or commit-record publication. Layout metadata and superblocks still work,
// so the array reaches the selected target exactly as a full filesystem would.
type arraySpaceFaultMember struct {
	*Local
	index int
	fail  *atomic.Int32
	kind  atomic.Int32 // 1=part, 2=record
}

func (m *arraySpaceFaultMember) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	if int(m.fail.Load()) == m.index {
		kind := m.kind.Load()
		if (kind == 1 && strings.Contains(key, "/parts/") && !strings.Contains(key, "/locks/")) ||
			(kind == 2 && strings.Contains(key, "/objects/")) {
			return fmt.Errorf("injected member ENOSPC: %w", syscall.ENOSPC)
		}
	}
	return m.Local.PutImmutable(ctx, key, r, size)
}

// TestArrayShortSourceLeavesNoCommit proves that a reader shorter than the
// declared size is rejected during spooling, before any member part or commit
// record is published, and that the same key can then be written normally.
func TestArrayShortSourceLeavesNoCommit(t *testing.T) {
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
			options := ArrayOptions{ID: "short-source-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*Local, c.n)
			for i := 0; i < len(members); i++ {
				local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
				if err != nil {
					t.Fatal(err)
				}
				members[i] = local
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: local})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			const key = "chunks/short-source"
			payload := bytes.Repeat([]byte("short source must not commit\n"), 1000)
			err = a.PutImmutable(ctx, key, bytes.NewReader(payload[:len(payload)/2]), int64(len(payload)))
			if err == nil || !strings.Contains(err.Error(), "array object size") {
				t.Fatalf("short source err=%v, want size mismatch", err)
			}
			if _, err := a.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("short source is visible through Stat: %v", err)
			}
			for _, index := range a.members(key) {
				if _, err := members[index].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("member %d exposes a commit record after short source: %v", index, err)
				}
			}
			if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatalf("retry with the declared size: %v", err)
			}
			if got := readArray(t, a, key); !bytes.Equal(got, payload) {
				t.Fatal("readback after the short-source retry differs")
			}
			assertNoTemporaryFiles(t, options.TempDir)
		})
	}
}

// TestArrayENOSPCPartsAndRecordFailClosed covers a full member filesystem at
// both the redundant-part and primary-record publication boundaries. A definite
// ENOSPC may not produce a visible commit; after space is restored the same key
// must converge without rewriting an acknowledged generation.
func TestArrayENOSPCPartsAndRecordFailClosed(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level          string
		n, group, k, m int
	}{
		{"raid1", 3, 0, 0, 0}, {"raid5", 4, 0, 0, 0}, {"raid6", 5, 0, 0, 0},
		{"raid10", 6, 0, 0, 0}, {"raid50", 6, 3, 0, 0}, {"raid60", 8, 4, 0, 0}, {"ec", 6, 0, 4, 2},
	}
	for _, c := range cases {
		for _, kind := range []struct {
			name string
			code int32
		}{{"part", 1}, {"record", 2}} {
			t.Run(c.level+"/"+kind.name, func(t *testing.T) {
				root := t.TempDir()
				fail := &atomic.Int32{}
				fail.Store(-1)
				options := ArrayOptions{ID: "enospc-" + c.level, Level: c.level, GroupSize: c.group, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
				members := make([]*arraySpaceFaultMember, c.n)
				for i := 0; i < c.n; i++ {
					local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
					if err != nil {
						t.Fatal(err)
					}
					member := &arraySpaceFaultMember{Local: local, index: i, fail: fail}
					member.kind.Store(kind.code)
					members[i] = member
					options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
				}
				a, err := NewArray(ctx, options)
				if err != nil {
					t.Fatal(err)
				}
				const key = "chunks/enospc"
				indices := a.members(key)
				if kind.code == 1 {
					fail.Store(int32(indices[len(indices)-1]))
				} else {
					fail.Store(int32(indices[0]))
				}
				payload := bytes.Repeat([]byte("out of space must not commit\n"), 3000)
				err = a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload)))
				if !errors.Is(err, syscall.ENOSPC) {
					t.Fatalf("write err=%v, want ENOSPC", err)
				}
				if _, err := a.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
					t.Fatalf("ENOSPC write is visible through Stat: %v", err)
				}
				for _, index := range indices {
					if _, err := members[index].Stat(ctx, arrayRecordKey(key)); !errors.Is(err, ErrNotFound) {
						t.Fatalf("member %d exposes a commit record after ENOSPC: %v", index, err)
					}
				}
				fail.Store(-1)
				if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
					t.Fatalf("retry after clearing ENOSPC: %v", err)
				}
				if got := readArray(t, a, key); !bytes.Equal(got, payload) {
					t.Fatal("readback after ENOSPC retry differs")
				}
				assertNoTemporaryFiles(t, options.TempDir)
			})
		}
	}
}
