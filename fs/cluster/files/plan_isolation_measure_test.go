package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/core"
)

// delayedPlanRead creates a controlled delay in a real HTTP/RPC fixture. This
// diagnostic does not represent steady-state throughput or distributed fault
// coverage; it permits paired measurements of unrelated-inode lock blocking.
type delayedPlanRead struct {
	core.DataFile
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *delayedPlanRead) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	f.once.Do(func() { close(f.entered) })
	select {
	case <-f.release:
		return f.DataFile.ReadAt(ctx, p, off)
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestPlanIsolationDelayMeasurement(t *testing.T) {
	for iteration := 0; iteration < 5; iteration++ {
		t.Run(fmt.Sprintf("sample-%d", iteration), func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
			writer := fixture.dial("writer", nil)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			first, err := writer.CreateData(ctx, 1, "delayed-read", 0)
			if err != nil {
				t.Fatal(err)
			}
			second, err := writer.CreateData(ctx, 1, "independent-truncate", 0)
			if err != nil {
				t.Fatal(err)
			}
			blocked := &delayedPlanRead{entered: make(chan struct{}), release: make(chan struct{})}
			fixture.server.mu.Lock()
			shared := fixture.server.files[first.Inode()]
			blocked.DataFile = shared.file
			shared.file = blocked
			fixture.server.mu.Unlock()
			var once sync.Once
			unblock := func() { once.Do(func() { close(blocked.release) }) }
			defer unblock()

			done := make(chan error, 1)
			go func() {
				_, err := first.ReadAt(ctx, make([]byte, 1), 0)
				done <- err
			}()
			select {
			case <-blocked.entered:
			case <-ctx.Done():
				t.Fatal("read did not reach controlled delay")
			}
			// Use the same fixed delay in both revisions. The timed operation is
			// only the second inode's RPC, not fixture creation or read release.
			timer := time.AfterFunc(150*time.Millisecond, unblock)
			defer timer.Stop()
			started := time.Now()
			err = second.Truncate(ctx, 1)
			elapsed := time.Since(started)
			if err != nil {
				t.Fatalf("independent truncate: %v", err)
			}
			t.Logf("independent_truncate_us=%d injected_read_delay_ms=150", elapsed.Microseconds())
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, io.EOF) {
					t.Fatalf("delayed read: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("delayed read did not finish")
			}
		})
	}
}
