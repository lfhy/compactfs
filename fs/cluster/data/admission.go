package data

import (
	"context"
	"time"
)

// acquireAdmission turns the non-blocking slot check into a bounded FIFO wait.
// It returns ErrBusy when the waiter queue is full or the wait expires. The
// caller still refuses before reading the request body or touching staging.
func acquireAdmission(ctx context.Context, slots, waiters chan struct{}, wait time.Duration) (func(), error) {
	select {
	case waiters <- struct{}{}:
		defer func() { <-waiters }()
	default:
		return nil, ErrBusy
	}
	timer := time.NewTimer(wait)
	select {
	case slots <- struct{}{}:
		if !timer.Stop() {
			<-timer.C
		}
		return func() { <-slots }, nil
	case <-timer.C:
		return nil, ErrBusy
	case <-ctx.Done():
		if !timer.Stop() {
			<-timer.C
		}
		return nil, ctx.Err()
	}
}
