package meta

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPublishedViewJoinsNamespaceRAMPublication(t *testing.T) {
	for _, cancelSample := range []bool{false, true} {
		t.Run(map[bool]string{false: "publish", true: "cancel"}[cancelSample], func(t *testing.T) {
			ctx := context.Background()
			base := &publicationGateEngine{Engine: NewMemoryEngine()}
			t.Cleanup(func() { _ = base.Close() })
			ns, err := OpenNamespace(ctx, base)
			if err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			releaseMutation := sync.OnceFunc(func() { close(release) })
			defer releaseMutation()
			base.afterUpdate = func() { close(entered); <-release }
			created := make(chan error, 1)
			go func() {
				_, err := ns.Create(ctx, 1, "pending", KindFile, 0o600, 0, 0)
				created <- err
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("mutation did not reach engine commit")
			}
			if _, err := ns.Lookup(1, "pending"); !errors.Is(err, ErrNotFound) {
				t.Fatalf("RAM published before Engine.Update returned: %v", err)
			}
			sampleCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			called, sampled := make(chan struct{}, 1), make(chan error, 1)
			go func() {
				sampled <- ns.ViewPublished(sampleCtx, func() error {
					called <- struct{}{}
					_, err := ns.Lookup(1, "pending")
					return err
				})
			}()
			select {
			case <-called:
				t.Fatal("sample passed an uncompleted RAM publication")
			case err := <-sampled:
				t.Fatalf("sample returned before publication: %v", err)
			case <-time.After(20 * time.Millisecond):
			}
			if cancelSample {
				cancel()
			}
			releaseMutation()
			if err := <-created; err != nil {
				t.Fatal(err)
			}
			err = <-sampled
			if cancelSample {
				if !errors.Is(err, context.Canceled) || len(called) != 0 {
					t.Fatalf("cancelled sample ran: calls=%d err=%v", len(called), err)
				}
			} else if err != nil || len(called) != 1 {
				t.Fatalf("sample did not see published RAM: calls=%d err=%v", len(called), err)
			}
		})
	}
}

type publicationGateEngine struct {
	Engine
	afterUpdate func()
}

func (e *publicationGateEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := e.Engine.Update(ctx, fn); err != nil {
		return err
	}
	if e.afterUpdate != nil {
		e.afterUpdate()
	}
	return nil
}
