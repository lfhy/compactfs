package backend

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func waitDirectoryRequests(t *testing.T, d *directorySync, want uint64) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		d.mu.Lock()
		got := d.requested
		d.mu.Unlock()
		if got >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("directory sync requests did not reach %d", want)
}

func TestDirectorySyncCoversRequestsCapturedBeforeSync(t *testing.T) {
	const waiters = 16
	d := &directorySync{}
	d.mu.Lock()
	d.requested = waiters - 1
	d.mu.Unlock()
	calls := 0
	if err := d.sync(func() error { calls++; return nil }); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("directory sync calls=%d, want one", calls)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.durable != waiters || d.active != nil {
		t.Fatalf("generation state=%+v, want durable=%d and idle", d, waiters)
	}
}

func TestDirectorySyncArrivalDuringSyncGetsNextGeneration(t *testing.T) {
	d := &directorySync{}
	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	var callsMu sync.Mutex
	calls := 0
	syncFn := func() error {
		callsMu.Lock()
		calls++
		call := calls
		callsMu.Unlock()
		if call == 1 {
			close(firstStarted)
			<-releaseFirst
		} else {
			close(secondStarted)
			<-releaseSecond
		}
		return nil
	}
	first := make(chan error, 1)
	go func() { first <- d.sync(syncFn) }()
	<-firstStarted
	second := make(chan error, 1)
	go func() { second <- d.sync(syncFn) }()
	waitDirectoryRequests(t, d, 2)
	close(releaseFirst)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second generation did not start")
	}
	if err := <-first; err != nil {
		t.Fatalf("first generation failed: %v", err)
	}
	close(releaseSecond)
	if err := <-second; err != nil {
		t.Fatalf("second generation failed: %v", err)
	}
	callsMu.Lock()
	gotCalls := calls
	callsMu.Unlock()
	if gotCalls != 2 {
		t.Fatalf("directory sync calls=%d, want two generations", gotCalls)
	}
}

func TestDirectorySyncFailureAllowsRetry(t *testing.T) {
	d := &directorySync{}
	wantErr := errors.New("directory sync failed")
	calls := 0
	syncFn := func() error {
		calls++
		if calls == 1 {
			return wantErr
		}
		return nil
	}
	if err := d.sync(syncFn); !errors.Is(err, wantErr) {
		t.Fatalf("first sync error=%v, want %v", err, wantErr)
	}
	if err := d.sync(syncFn); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if calls != 2 {
		t.Fatalf("sync calls=%d, want retry", calls)
	}
}
