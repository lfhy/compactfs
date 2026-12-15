package core

import (
	"testing"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
)

func TestShouldYieldCompactionForPendingRawWork(t *testing.T) {
	tests := []struct {
		name           string
		rawPending     int64
		stagingEnabled bool
		underPressure  bool
		want           bool
	}{
		{name: "pending raw", rawPending: 1, stagingEnabled: true, want: true},
		{name: "no raw work", rawPending: 0, stagingEnabled: true, want: false},
		{name: "raw cache pressure bypasses yield", rawPending: 1, stagingEnabled: true, underPressure: true, want: false},
		{name: "direct backend", rawPending: 1, stagingEnabled: false, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldYieldCompaction(test.rawPending, test.stagingEnabled, test.underPressure); got != test.want {
				t.Fatalf("shouldYieldCompaction(%d, %t, %t)=%t, want %t", test.rawPending, test.stagingEnabled, test.underPressure, got, test.want)
			}
		})
	}
}

func TestCompactionDelayKeepsQuietWindowAfterRawCompletion(t *testing.T) {
	now := time.Unix(100, 0)
	last := now.Add(-20 * time.Millisecond).UnixNano()
	for _, test := range []struct {
		name           string
		rawPending     int64
		foreground     int64
		rawLast        int64
		stagingEnabled bool
		underPressure  bool
		want           time.Duration
	}{
		{name: "pending raw uses bounded poll", rawPending: 1, rawLast: last, stagingEnabled: true, want: compactionRawYield},
		{name: "foreground write uses bounded poll", foreground: 1, rawLast: now.Add(-compactionQuietPeriod).UnixNano(), stagingEnabled: true, want: compactionRawYield},
		{name: "quiet window", rawLast: last, stagingEnabled: true, want: 80 * time.Millisecond},
		{name: "quiet expired", rawLast: now.Add(-compactionQuietPeriod).UnixNano(), stagingEnabled: true},
		{name: "pressure bypass", rawLast: last, stagingEnabled: true, underPressure: true},
		{name: "disabled", rawLast: last, underPressure: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := compactionDelay(test.rawPending, test.rawLast, test.foreground, test.stagingEnabled, test.underPressure, now); got != test.want {
				t.Fatalf("compactionDelay(%d, %d, %d, %t, %t)=%s, want %s", test.rawPending, test.rawLast, test.foreground, test.stagingEnabled, test.underPressure, got, test.want)
			}
		})
	}
}

func TestForegroundPartialWriteRefreshesCompactionQuietWindow(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	h := stageHandle(t, x, "partial-quiet-window")
	old := time.Now().Add(-2 * compactionQuietPeriod).UnixNano()
	x.f.rawLastActivity.Store(old)
	if err := h.writeBuffered(t.Context(), []byte{'x'}, 0); err != nil {
		t.Fatal(err)
	}
	last := x.f.rawLastActivity.Load()
	if last <= old {
		t.Fatalf("partial foreground write did not refresh raw activity: old=%d last=%d", old, last)
	}
	if delay := compactionDelay(0, last, 0, true, false, time.Now()); delay <= 0 {
		t.Fatalf("partial foreground write did not retain quiet window: delay=%s", delay)
	}
}

func TestBeginForegroundWriteIsIdempotentAndKeepsCompactionBehindTransfer(t *testing.T) {
	x := openStageFixture(t, t.TempDir(), codec.Raw{}, backend.NewMemory(), 32<<10)
	defer x.close(t)
	release := x.f.BeginForegroundWrite()
	if got := x.f.foregroundWrites.Load(); got != 1 {
		t.Fatalf("foreground write hint count=%d, want 1", got)
	}
	if delay := compactionDelay(0, x.f.rawLastActivity.Load(), x.f.foregroundWrites.Load(), true, false, time.Now()); delay != compactionRawYield {
		t.Fatalf("foreground transfer delay=%s, want %s", delay, compactionRawYield)
	}
	release()
	release()
	if got := x.f.foregroundWrites.Load(); got != 0 {
		t.Fatalf("idempotent release left foreground write hint count=%d", got)
	}
}
