package backend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
)

type ownerTestBackend struct {
	ImmutableOwnerStore
	Backend
}

func TestImmutableOwnerStoreConditionalRelease(t *testing.T) {
	cases := []struct {
		name string
		open func(*testing.T) ownerTestBackend
	}{
		{name: "memory", open: func(*testing.T) ownerTestBackend {
			b := NewMemory()
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
		{name: "local", open: func(t *testing.T) ownerTestBackend {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
		{name: "prefix", open: func(t *testing.T) ownerTestBackend {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			p := Prefix{Base: b, Prefix: "tenant"}
			return ownerTestBackend{ImmutableOwnerStore: p, Backend: p}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			b := c.open(t)
			const key = "locks/object"
			first, err := b.AcquireOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if !first.Valid() {
				t.Fatal("first acquisition returned an invalid lease")
			}
			if _, err := b.AcquireOwner(ctx, key); !errors.Is(err, ErrExists) {
				t.Fatalf("occupied owner marker: %v", err)
			}
			if err := b.ReleaseOwner(ctx, key, OwnerLease{}); !errors.Is(err, ErrOwnerLost) {
				t.Fatalf("zero lease: %v", err)
			}
			if _, err := b.Stat(ctx, key); err != nil {
				t.Fatalf("zero lease changed the marker: %v", err)
			}

			// Simulate an operator removing a fail-closed marker and a new owner
			// taking over. The old owner's delayed release must be fenced.
			if err := b.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			second, err := b.AcquireOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if err := b.ReleaseOwner(ctx, key, first); !errors.Is(err, ErrOwnerLost) {
				t.Fatalf("late release: %v", err)
			}
			if _, err := b.Stat(ctx, key); err != nil {
				t.Fatalf("late release deleted the replacement: %v", err)
			}
			if err := b.ReleaseOwner(ctx, key, second); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Stat(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("released marker remains: %v", err)
			}
			if err := b.ReleaseOwner(ctx, key, second); !errors.Is(err, ErrNotFound) {
				t.Fatalf("repeated release: %v", err)
			}
		})
	}
}

func TestImmutableOwnerStoreSingleWinner(t *testing.T) {
	cases := []struct {
		name string
		open func(*testing.T) ImmutableOwnerStore
	}{
		{name: "memory", open: func(*testing.T) ImmutableOwnerStore { return NewMemory() }},
		{name: "local", open: func(t *testing.T) ImmutableOwnerStore {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return b
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			store := c.open(t)
			const workers = 16
			results := make(chan error, workers)
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := store.AcquireOwner(ctx, "locks/shared")
					results <- err
				}()
			}
			wg.Wait()
			close(results)
			winners := 0
			for err := range results {
				switch {
				case err == nil:
					winners++
				case !errors.Is(err, ErrExists):
					t.Errorf("unexpected acquisition result: %v", err)
				}
			}
			if winners != 1 {
				t.Fatalf("acquisition winners = %d, want 1", winners)
			}
		})
	}
}

func TestImmutableOwnerInspectAndConditionalCleanup(t *testing.T) {
	cases := []struct {
		name string
		open func(*testing.T) ownerTestBackend
	}{
		{name: "memory", open: func(*testing.T) ownerTestBackend {
			b := NewMemory()
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
		{name: "local", open: func(t *testing.T) ownerTestBackend {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
		{name: "prefix", open: func(t *testing.T) ownerTestBackend {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			p := Prefix{Base: b, Prefix: "tenant"}
			return ownerTestBackend{ImmutableOwnerStore: p, Backend: p}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			b := c.open(t)
			maintenance, ok := b.Backend.(ImmutableOwnerMaintenance)
			if !ok {
				t.Fatal("owner backend does not expose maintenance")
			}
			const key = "locks/object"
			if _, err := maintenance.InspectOwner(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("inspect absent marker: %v", err)
			}
			first, err := b.AcquireOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			marker, err := maintenance.InspectOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if !marker.Valid() || marker.Size() != 32 || len(marker.Fingerprint()) != 64 {
				t.Fatalf("unexpected marker description: %+v", marker)
			}
			if err := maintenance.RemoveOwnerIfUnchanged(ctx, key, OwnerMarker{}); !errors.Is(err, ErrOwnerChanged) {
				t.Fatalf("zero inspection: %v", err)
			}
			changed := marker
			changed.fingerprint = strings.Repeat("0", 64)
			if err := maintenance.RemoveOwnerIfUnchanged(ctx, key, changed); !errors.Is(err, ErrOwnerChanged) {
				t.Fatalf("changed fingerprint: %v", err)
			}
			if _, err := b.Stat(ctx, key); err != nil {
				t.Fatalf("rejected cleanup deleted the marker: %v", err)
			}

			// A replacement has a different complete-body fingerprint. Cleanup of
			// the old inspection must leave it intact.
			if err := b.ReleaseOwner(ctx, key, first); err != nil {
				t.Fatal(err)
			}
			second, err := b.AcquireOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if err := maintenance.RemoveOwnerIfUnchanged(ctx, key, marker); !errors.Is(err, ErrOwnerChanged) {
				t.Fatalf("stale cleanup: %v", err)
			}
			if _, err := b.Stat(ctx, key); err != nil {
				t.Fatalf("stale cleanup deleted the replacement: %v", err)
			}
			replacement, err := maintenance.InspectOwner(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if replacement.Fingerprint() == marker.Fingerprint() {
				t.Fatal("replacement reused the inspected marker identity")
			}
			if err := maintenance.RemoveOwnerIfUnchanged(ctx, key, replacement); err != nil {
				t.Fatal(err)
			}
			if _, err := maintenance.InspectOwner(ctx, key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("cleaned marker remains: %v", err)
			}
			if err := maintenance.RemoveOwnerIfUnchanged(ctx, key, replacement); !errors.Is(err, ErrNotFound) {
				t.Fatalf("repeated cleanup: %v", err)
			}
			if err := b.ReleaseOwner(ctx, key, second); !errors.Is(err, ErrNotFound) {
				t.Fatalf("old acquisition remained releasable: %v", err)
			}
		})
	}
}

func TestImmutableOwnerMaintenanceUnsupportedPrefix(t *testing.T) {
	p := Prefix{Base: immutableOnlyMemory{inner: NewMemory()}, Prefix: "tenant"}
	maintenance := p
	if _, err := maintenance.InspectOwner(context.Background(), "locks/object"); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported inspect: %v", err)
	}
	if err := maintenance.RemoveOwnerIfUnchanged(context.Background(), "locks/object", OwnerMarker{}); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported cleanup: %v", err)
	}
	if err := p.ProbeOwnerCleanup(context.Background(), "probes/owner"); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported probe: %v", err)
	}
}

func TestMemoryOwnerMaintenanceRejectsPlainObjectABA(t *testing.T) {
	ctx := context.Background()
	b := NewMemory()
	const key = "locks/plain"
	data := make([]byte, 32)
	for i := range data {
		data[i] = byte(i + 1)
	}
	if err := b.Put(ctx, key, strings.NewReader(string(data)), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if _, err := b.InspectOwner(ctx, key); !errors.Is(err, ErrNotOwnerMarker) {
		t.Fatalf("plain object inspected as an owner: %v", err)
	}
	observed, err := inspectOwnerMarker(ctx, key, "", strings.NewReader(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, key, observed); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("plain object cleanup: %v", err)
	}
	if _, err := b.Stat(ctx, key); err != nil {
		t.Fatalf("plain object was deleted as an owner marker: %v", err)
	}

	lease, err := b.AcquireOwner(ctx, "locks/replaced")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := b.InspectOwner(ctx, "locks/replaced")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Put(ctx, "locks/replaced", strings.NewReader(string(data)), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if err := b.RemoveOwnerIfUnchanged(ctx, "locks/replaced", owner); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("ordinary overwrite cleanup: %v", err)
	}
	if err := b.ReleaseOwner(ctx, "locks/replaced", lease); !errors.Is(err, ErrOwnerLost) {
		t.Fatalf("ordinary overwrite retained owner authority: %v", err)
	}
}

func TestOwnerMaintenanceRequiresExactMarkerSize(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(*testing.T) ownerTestBackend
	}{
		{name: "memory", open: func(*testing.T) ownerTestBackend {
			b := NewMemory()
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
		{name: "local", open: func(t *testing.T) ownerTestBackend {
			b, err := NewLocal(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			return ownerTestBackend{ImmutableOwnerStore: b, Backend: b}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			b := tc.open(t)
			maintenance := b.Backend.(ImmutableOwnerMaintenance)
			for _, size := range []int{0, 31, 33} {
				key := fmt.Sprintf("locks/size-%d", size)
				if err := b.Put(ctx, key, strings.NewReader(strings.Repeat("x", size)), int64(size)); err != nil {
					t.Fatal(err)
				}
				if _, err := maintenance.InspectOwner(ctx, key); !errors.Is(err, ErrNotOwnerMarker) {
					t.Fatalf("size %d inspection: %v", size, err)
				}
			}
		})
	}
}

func TestOwnerMarkerCannotBeReusedAcrossPrefixes(t *testing.T) {
	ctx := context.Background()
	base, err := NewLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	first := Prefix{Base: base, Prefix: "tenant-a"}
	second := Prefix{Base: base, Prefix: "tenant-b"}
	const key = "locks/object"
	if _, err := first.AcquireOwner(ctx, key); err != nil {
		t.Fatal(err)
	}
	marker, err := first.InspectOwner(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.RemoveOwnerIfUnchanged(ctx, key, marker); !errors.Is(err, ErrOwnerChanged) {
		t.Fatalf("cross-prefix marker cleanup: %v", err)
	}
	if _, err := first.InspectOwner(ctx, key); err != nil {
		t.Fatalf("cross-prefix cleanup deleted the original marker: %v", err)
	}
	if err := first.RemoveOwnerIfUnchanged(ctx, key, marker); err != nil {
		t.Fatalf("original prefix cleanup: %v", err)
	}
}
