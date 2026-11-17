package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
)

func TestMetadataDeliveryCloseJoinsStatusBeforeBorrowedEngineClose(t *testing.T) {
	ctx := context.Background()
	base := &metadataStatusEngine{Engine: meta.NewMemoryEngine()}
	home, err := replica.NewHomeEngine(ctx, base, meta.HomeConfig{Domain: "namespace", HomeIncarnation: "home", HomeEpoch: "one"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = home.Close() })
	outbox, err := meta.NewOutbox(base, "namespace")
	if err != nil {
		t.Fatal(err)
	}
	d := &metadataDelivery{outbox: outbox, home: home, cancel: func() {}, errors: make(map[string]string)}
	entered, release := make(chan struct{}), make(chan struct{})
	releaseStatus := sync.OnceFunc(func() { close(release) })
	defer releaseStatus()
	base.onView = func() { close(entered); <-release }
	done := make(chan error, 1)
	go func() { _, err := d.Status(ctx); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("status did not enter borrowed outbox view")
	}
	closed := make(chan struct{})
	go func() { d.Close(); close(closed) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		d.mu.Lock()
		sealed := d.closed
		d.mu.Unlock()
		if sealed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Close did not seal diagnostic admission")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-closed:
		t.Fatal("Close passed a diagnostic reader of the borrowed engine")
	case <-time.After(20 * time.Millisecond):
	}
	if _, err := d.Status(ctx); !errors.Is(err, replica.ErrEventualClosed) {
		t.Fatalf("Close did not seal diagnostic admission: %v", err)
	}
	releaseStatus()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not join the diagnostic reader")
	}
	if err := home.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Status(ctx); !errors.Is(err, replica.ErrEventualClosed) {
		t.Fatalf("closed diagnostics accessed closed engine: %v", err)
	}
}

type metadataStatusEngine struct {
	meta.Engine
	onView func()
}

func (e *metadataStatusEngine) Sync(ctx context.Context) error { return ctx.Err() }
func (e *metadataStatusEngine) View(ctx context.Context, fn func(meta.ReadTx) error) error {
	if e.onView != nil {
		e.onView()
	}
	return e.Engine.View(ctx, fn)
}
