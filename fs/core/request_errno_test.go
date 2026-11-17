package core

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/quota"
)

type requestErrnoCustom struct {
	match error
	value syscall.Errno
}

func (e requestErrnoCustom) Error() string        { return "custom error" }
func (e requestErrnoCustom) Is(target error) bool { return target == e.match }
func (e requestErrnoCustom) As(target any) bool {
	if value, ok := target.(*syscall.Errno); ok {
		*value = e.value
		return true
	}
	return false
}

// A non-comparable dynamic error must remain safe; it also checks that all
// causes are considered before falling through to an errno value.
type requestErrnoCauses []error

func (e requestErrnoCauses) Error() string   { return "slice error" }
func (e requestErrnoCauses) Unwrap() []error { return e }

type requestErrnoDefined syscall.Errno

func (e requestErrnoDefined) Error() string { return syscall.Errno(e).Error() }

func TestRequestErrnoExactStatuses(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancelDeadline()
	for _, state := range []struct {
		name        string
		ctx         context.Context
		interrupted syscall.Errno
	}{
		{"healthy", context.Background(), syscall.EIO},
		{"canceled", canceled, syscall.EINTR},
		{"deadline", deadline, syscall.EINTR},
	} {
		t.Run(state.name, func(t *testing.T) {
			for _, status := range []syscall.Errno{0, syscall.EIO, syscall.EPERM, syscall.ENOENT, syscall.ENOSPC, syscall.ECANCELED, syscall.Errno(4095), syscall.EINTR} {
				t.Run(fmt.Sprintf("errno%d", status), func(t *testing.T) {
					want := status
					if status == syscall.EINTR {
						want = state.interrupted
					}
					if got := RequestErrno(state.ctx, status); got != want {
						t.Fatalf("got %v want %v", got, want)
					}
				})
			}
		})
	}
}

func TestRequestErrnoRetainsWrappedAndCustomPrecedence(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancelDeadline()
	pointer := syscall.EPERM
	for _, state := range []struct {
		name     string
		ctx      context.Context
		canceled bool
	}{
		{"healthy", context.Background(), false}, {"canceled", canceled, true}, {"deadline", deadline, true},
	} {
		t.Run(state.name, func(t *testing.T) {
			interrupted, quotaCanceled := syscall.EIO, syscall.EIO
			if state.canceled {
				interrupted, quotaCanceled = syscall.EINTR, syscall.ENOSPC
			}
			for _, tc := range []struct {
				name string
				err  error
				want syscall.Errno
			}{
				{"nil", nil, 0},
				{"wrapped-zero", fmt.Errorf("wrapped: %w", syscall.Errno(0)), 0},
				{"wrapped-eio", fmt.Errorf("wrapped: %w", syscall.EIO), syscall.EIO},
				{"wrapped-eintr", fmt.Errorf("wrapped: %w", syscall.EINTR), interrupted},
				{"context-canceled", context.Canceled, interrupted},
				{"context-deadline", context.DeadlineExceeded, syscall.EIO},
				{"home-backpressure", meta.ErrMutationBackpressure, syscall.EAGAIN},
				{"wrapped-home-backpressure", fmt.Errorf("create: %w", meta.ErrMutationBackpressure), syscall.EAGAIN},
				{"joined-home-backpressure-errno", errors.Join(syscall.EIO, meta.ErrMutationBackpressure), syscall.EAGAIN},
				{"home-epoch", meta.ErrHomeEpoch, syscall.ESTALE},
				{"wrapped-home-epoch", fmt.Errorf("lookup: %w", meta.ErrHomeEpoch), syscall.ESTALE},
				{"joined-home-epoch-errno", errors.Join(syscall.EAGAIN, meta.ErrHomeEpoch), syscall.ESTALE},
				{"home-unavailable", meta.ErrHomeUnavailable, syscall.EIO},
				{"wrapped-home-unavailable", fmt.Errorf("commit: %w", meta.ErrHomeUnavailable), syscall.EIO},
				{"uncertain-home-canceled", errors.Join(meta.ErrHomeUnavailable, context.Canceled), syscall.EIO},
				{"uncertain-home-retry-errno", errors.Join(meta.ErrHomeUnavailable, syscall.EAGAIN), syscall.EIO},
				{"uncertain-home-backpressure", errors.Join(meta.ErrHomeUnavailable, meta.ErrMutationBackpressure), syscall.EIO},
				{"uncertain-home-epoch", errors.Join(meta.ErrHomeUnavailable, meta.ErrHomeEpoch), syscall.EIO},
				{"joined-quota-errno", errors.Join(syscall.EPERM, quota.ErrExceeded), syscall.ENOSPC},
				{"joined-zero-notfound", errors.Join(syscall.Errno(0), meta.ErrNotFound), syscall.ENOENT},
				{"joined-quota-canceled", errors.Join(quota.ErrExceeded, context.Canceled), quotaCanceled},
				{"joined-quota-eintr", errors.Join(quota.ErrExceeded, syscall.EINTR), quotaCanceled},
				{"custom-Is-before-As", requestErrnoCustom{match: quota.ErrExceeded, value: syscall.EPERM}, syscall.ENOSPC},
				{"custom-cancel-before-As", requestErrnoCustom{match: context.Canceled, value: syscall.EPERM}, interrupted},
				// An As-only EINTR does not match errors.Is(EINTR); keep the
				// existing result rather than applying the raw status rule later.
				{"custom-As-only-eintr", requestErrnoCustom{value: syscall.EINTR}, syscall.EINTR},
				{"non-comparable", requestErrnoCauses{syscall.EPERM, quota.ErrExceeded}, syscall.ENOSPC},
				{"non-comparable-cancel", requestErrnoCauses{context.Canceled, syscall.EPERM}, interrupted},
				{"pointer-not-exact", &pointer, syscall.EIO},
				{"defined-not-exact", requestErrnoDefined(syscall.EPERM), syscall.EIO},
			} {
				t.Run(tc.name, func(t *testing.T) {
					if got := RequestErrno(state.ctx, tc.err); got != tc.want {
						t.Fatalf("got %v want %v", got, tc.want)
					}
				})
			}
		})
	}
}
