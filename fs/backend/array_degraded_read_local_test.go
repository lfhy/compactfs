package backend

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
)

type arrayReadFaultMember struct {
	*Local
	down atomic.Bool
}

func (m *arrayReadFaultMember) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if m.down.Load() {
		return nil, fmt.Errorf("injected member read EIO: %w", syscall.EIO)
	}
	return m.Local.Get(ctx, key)
}

func (m *arrayReadFaultMember) Stat(ctx context.Context, key string) (Object, error) {
	if m.down.Load() {
		return Object{}, fmt.Errorf("injected member read EIO: %w", syscall.EIO)
	}
	return m.Local.Stat(ctx, key)
}

// TestArrayConcurrentDegradedReadsOnRealLocal takes selected real Local
// members offline after a committed write and runs concurrent full-object
// reads. RAID5 tolerates one lost member and EC(k=4,m=2) two; one further loss
// must fail the read closed, and restoring a member must recover it.
func TestArrayConcurrentDegradedReadsOnRealLocal(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		level         string
		n, k, m, lost int
	}{
		{"raid5", 4, 0, 0, 1},
		{"ec", 6, 4, 2, 2},
	}
	for _, c := range cases {
		t.Run(c.level, func(t *testing.T) {
			root := t.TempDir()
			options := ArrayOptions{ID: "degraded-read-" + c.level, Level: c.level, DataShards: c.k, ParityShards: c.m, TempDir: t.TempDir(), Parallel: c.n}
			members := make([]*arrayReadFaultMember, c.n)
			for i := 0; i < c.n; i++ {
				local, err := NewLocal(filepath.Join(root, fmt.Sprintf("member-%d", i)))
				if err != nil {
					t.Fatal(err)
				}
				member := &arrayReadFaultMember{Local: local}
				members[i] = member
				options.Members = append(options.Members, ArrayMember{ID: fmt.Sprintf("m%d", i), Backend: member})
			}
			a, err := NewArray(ctx, options)
			if err != nil {
				t.Fatal(err)
			}
			const key = "chunks/degraded-read"
			payload := bytes.Repeat([]byte("degraded concurrent read on real Local\n"), 4000)
			if err := a.PutImmutable(ctx, key, bytes.NewReader(payload), int64(len(payload))); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Stat(ctx, key); err != nil {
				t.Fatal(err)
			}
			indices := a.members(key)
			for i := 0; i < c.lost; i++ {
				members[indices[len(indices)-1-i]].down.Store(true)
			}
			readers := 16
			rounds := 25
			var wg sync.WaitGroup
			errs := make(chan error, readers)
			for r := 0; r < readers; r++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < rounds; i++ {
						got, err := readArrayPayload(ctx, a, key)
						if err != nil {
							errs <- err
							return
						}
						if !bytes.Equal(got, payload) {
							errs <- fmt.Errorf("degraded read payload differs: got=%d want=%d", len(got), len(payload))
							return
						}
					}
				}()
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			// Stat is the full-redundancy view: degraded reads stay available, but
			// Stat must keep reporting that not every selected member can serve
			// the object until redundancy is restored.
			if _, err := a.Stat(ctx, key); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("Stat with %d degraded members err=%v, want ErrArrayUnavailable", c.lost, err)
			}
			// One more member loss exceeds redundancy and must fail closed.
			members[indices[0]].down.Store(true)
			if _, err := readArrayPayload(ctx, a, key); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("over-tolerance read err=%v, want ErrArrayUnavailable", err)
			}
			members[indices[0]].down.Store(false)
			got, err := readArrayPayload(ctx, a, key)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("read after restoring a member err=%v equal=%t", err, bytes.Equal(got, payload))
			}
			if _, err := a.Stat(ctx, key); !errors.Is(err, ErrArrayUnavailable) {
				t.Fatalf("Stat still has %d degraded members, err=%v", c.lost, err)
			}
			for _, index := range indices {
				members[index].down.Store(false)
			}
			if _, err := a.Stat(ctx, key); err != nil {
				t.Fatalf("Stat after restoring full redundancy: %v", err)
			}
		})
	}
}

func readArrayPayload(ctx context.Context, a *Array, key string) ([]byte, error) {
	r, err := a.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	got, readErr := io.ReadAll(r)
	closeErr := r.Close()
	return got, errors.Join(readErr, closeErr)
}
