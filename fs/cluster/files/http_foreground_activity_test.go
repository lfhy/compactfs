package files

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/core"
)

type foregroundActivityAccess struct {
	core.Access
	started  atomic.Int32
	released atomic.Int32
}

func (a *foregroundActivityAccess) BeginForegroundWrite() func() {
	a.started.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() { a.released.Add(1) })
	}
}

func TestHTTPWriteTransferReportsForegroundActivityUntilCompletion(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), true, 64<<10)
	client := f.dial("writer", nil)
	file, err := client.CreateData(context.Background(), 1, "foreground-activity", 0)
	if err != nil {
		t.Fatal(err)
	}
	activity := &foregroundActivityAccess{Access: f.storage}
	f.server.cfg.FileSystem = activity
	payload := []byte("body transfer remains foreground until the acknowledged write completes")
	n, err := file.WriteAt(context.Background(), payload, 0)
	if err != nil || n != len(payload) {
		t.Fatalf("WriteAt n=%d err=%v", n, err)
	}
	if got := activity.started.Load(); got != 1 {
		t.Fatalf("foreground transfer starts=%d, want 1", got)
	}
	if got := activity.released.Load(); got != 1 {
		t.Fatalf("foreground transfer releases=%d, want 1", got)
	}
}

var _ core.ForegroundWriteActivity = (*foregroundActivityAccess)(nil)
