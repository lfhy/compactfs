package core

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/quota"
)

var benchmarkRequestErrnoSink syscall.Errno

// This common source compiles against both versions. It measures only error
// conversion in RAM; no file/metadata I/O, FUSE throughput or cancellation race.
func BenchmarkRequestErrnoStatus(b *testing.B) {
	healthy := context.Background()
	canceled, cancel := context.WithCancel(healthy)
	cancel()
	deadline, cancelDeadline := context.WithDeadline(healthy, time.Unix(1, 0))
	b.Cleanup(cancelDeadline)
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want syscall.Errno
	}{
		{"Nil", healthy, nil, 0},
		{"RawZero", healthy, syscall.Errno(0), 0},
		{"RawEIO", healthy, syscall.EIO, syscall.EIO},
		{"RawEINTRHealthy", healthy, syscall.EINTR, syscall.EIO},
		{"RawEINTRCanceled", canceled, syscall.EINTR, syscall.EINTR},
		{"RawEINTRDeadline", deadline, syscall.EINTR, syscall.EINTR},
		{"WrappedZero", healthy, fmt.Errorf("wrapped: %w", syscall.Errno(0)), 0},
		{"WrappedEIO", healthy, fmt.Errorf("wrapped: %w", syscall.EIO), syscall.EIO},
		{"WrappedEINTRHealthy", healthy, fmt.Errorf("wrapped: %w", syscall.EINTR), syscall.EIO},
		{"JoinedQuotaErrno", healthy, errors.Join(syscall.EPERM, quota.ErrExceeded), syscall.ENOSPC},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var status syscall.Errno
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				status = RequestErrno(tc.ctx, tc.err)
			}
			b.StopTimer()
			benchmarkRequestErrnoSink = status
			if status != tc.want {
				b.Fatalf("got %v want %v", status, tc.want)
			}
		})
	}
}
