package files

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/core"
)

// blockingCompatibilityWrite lets the test distinguish the Files service's
// shared-file scheduling from core's own DataFile lifecycle locks. Both HTTP
// bodies must reach WriteAt before either is released.
type blockingCompatibilityWrite struct {
	core.DataFile
	entered atomic.Int32
	second  chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingCompatibilityWrite) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if f.entered.Add(1) == 2 {
		close(f.second)
	}
	select {
	case <-f.release:
		return f.DataFile.WriteAt(ctx, p, off)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (f *blockingCompatibilityWrite) stop() {
	f.once.Do(func() { close(f.release) })
}

func TestConcurrentCompatibilityWritesBypassSharedFileSerialization(t *testing.T) {
	f := newHTTPTransferFixture(t, 1<<20, nil)
	f.server.cfg.ConcurrentWrites = true
	f.server.mu.Lock()
	shared := f.server.files[f.file.Inode()]
	probe := &blockingCompatibilityWrite{DataFile: shared.file, second: make(chan struct{}), release: make(chan struct{})}
	shared.file = probe
	f.server.mu.Unlock()
	defer probe.stop()

	payloads := [][]byte{[]byte("first compatibility body"), []byte("second compatibility body")}
	plans := make([]*plan, len(payloads))
	for i, payload := range payloads {
		r, err := f.file.call(context.Background(), "write.plan", request{Offset: int64(i) * (64 << 10), Size: int64(len(payload)), Hash: chunk.Hash(payload)})
		if err != nil || r.Plan == nil {
			t.Fatalf("write plan %d: plan=%v err=%v", i, r.Plan != nil, err)
		}
		plans[i] = r.Plan
	}

	results := make(chan error, len(payloads))
	for i, payload := range payloads {
		go func(i int, payload []byte) {
			body, err := f.client.transfer(context.Background(), *plans[i], payload)
			if err == nil {
				var ack reply
				err = json.Unmarshal(body, &ack)
				if err == nil {
					err = ack.err()
				}
				if err == nil && ack.N != len(payload) {
					err = errors.New("compatibility write acknowledgement length mismatch")
				}
			}
			results <- err
		}(i, payload)
	}

	select {
	case <-probe.second:
	case <-time.After(2 * time.Second):
		t.Fatal("concurrent compatibility writes were serialized by sharedFile.mu")
	}
	probe.stop()
	for range payloads {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
}

func TestConcurrentCompatibilityWriteBlocksCloseUntilCoreWriteReturns(t *testing.T) {
	f := newHTTPTransferFixture(t, 1<<20, nil)
	f.server.cfg.ConcurrentWrites = true
	f.server.mu.Lock()
	shared := f.server.files[f.file.Inode()]
	probe := &blockingCompatibilityWrite{DataFile: shared.file, second: make(chan struct{}), release: make(chan struct{})}
	shared.file = probe
	f.server.mu.Unlock()
	defer probe.stop()

	payload := []byte("close must wait for the in-flight compatibility write")
	r, err := f.file.call(context.Background(), "write.plan", request{Size: int64(len(payload)), Hash: chunk.Hash(payload)})
	if err != nil || r.Plan == nil {
		t.Fatalf("write plan: plan=%v err=%v", r.Plan != nil, err)
	}
	writeDone := make(chan error, 1)
	go func() {
		body, err := f.client.transfer(context.Background(), *r.Plan, payload)
		if err == nil {
			var ack reply
			err = json.Unmarshal(body, &ack)
			if err == nil {
				err = ack.err()
			}
		}
		writeDone <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for probe.entered.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if probe.entered.Load() == 0 {
		t.Fatal("compatibility write did not reach core")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- f.file.Close(context.Background()) }()
	select {
	case err := <-closeDone:
		t.Fatalf("close overtook the in-flight compatibility write: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	probe.stop()
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
}
