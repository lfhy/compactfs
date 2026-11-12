//go:build ignore

// SPDX-License-Identifier: MIT
package main

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestLookupPathRetriesOnlyInterruptedOpen(t *testing.T) {
	for _, tc := range []struct {
		name     string
		openErrs []error
		closeErr error
		wantErr  error
		retries  int64
		closes   int
	}{
		{name: "consecutive interruptions then success", openErrs: []error{unix.EINTR, unix.EINTR, nil}, retries: 2, closes: 1},
		{name: "real IO error", openErrs: []error{unix.EIO}, wantErr: unix.EIO},
		{name: "interruption then IO error", openErrs: []error{unix.EINTR, unix.EIO}, wantErr: unix.EIO, retries: 1},
		{name: "close interruption is not retried", openErrs: []error{nil}, closeErr: unix.EINTR, wantErr: unix.EINTR, closes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const path, fd = "/owned/fixture/file", 42
			opens, closes := 0, 0
			retries, err := lookupPath(path, func(dirFD int, got string, flags int, mode uint32) (int, error) {
				if dirFD != unix.AT_FDCWD || got != path || flags != unix.O_PATH|unix.O_CLOEXEC || mode != 0 {
					t.Fatalf("open arguments: %d %q %#x %#o", dirFD, got, flags, mode)
				}
				// The finite injected sequence also bounds the regression if a
				// non-EINTR error is accidentally retried.
				if opens >= len(tc.openErrs) {
					t.Fatal("unexpected additional open")
				}
				openErr := tc.openErrs[opens]
				opens++
				if openErr != nil {
					return -1, openErr
				}
				return fd, nil
			}, func(got int) error {
				closes++
				if got != fd || closes > 1 {
					t.Fatalf("close ownership: fd=%d calls=%d", got, closes)
				}
				return tc.closeErr
			})
			if err != tc.wantErr || retries != tc.retries || opens != len(tc.openErrs) || closes != tc.closes {
				t.Fatalf("err=%v retries=%d opens=%d closes=%d; want %v %d %d %d", err, retries, opens, closes, tc.wantErr, tc.retries, len(tc.openErrs), tc.closes)
			}
		})
	}
}
