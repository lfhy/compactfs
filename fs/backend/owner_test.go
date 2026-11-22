package backend

import (
	"context"
	"errors"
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
