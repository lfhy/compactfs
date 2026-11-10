package clusterruntime

import (
	"context"
	"fmt"
	"os"
	"time"

	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// RegisterGatewayDynamic reads a fresh role and term for each renewal.
// Discovery advertises the authority's decision; it never elects a leader.
// The callback must return promptly and must be safe during runtime shutdown.
// The returned stop function cancels and joins the renewal goroutine.
func RegisterGatewayDynamic(parent context.Context, gateway, key string, current func() clustergateway.Registration) func() {
	return registerGatewayServiceInterval(parent, gateway, key, current, 3*time.Second)
}

func registerGatewayServiceInterval(parent context.Context, gateway, key string, current func() clustergateway.Registration, interval time.Duration) func() {
	if gateway == "" || current == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var previous clustergateway.Registration
		havePrevious := false
		nextRenewal := time.Time{}
		for ctx.Err() == nil {
			registration := current()
			if !havePrevious || previous != registration || !time.Now().Before(nextRenewal) {
				call, stop := context.WithTimeout(ctx, 3*time.Second)
				_, err := clustergateway.Register(call, gateway, registration, key)
				stop()
				if err != nil && ctx.Err() == nil {
					fmt.Fprintf(os.Stderr, "compactfs gateway registration retry service=%s: %v\n", registration.ID, err)
				}
				previous, havePrevious, nextRenewal = registration, true, time.Now().Add(interval)
			}
			// Status polling is local. Only role/term/address changes cause an
			// early network renewal; a stable service keeps the normal cadence.
			timer := time.NewTimer(min(interval, 100*time.Millisecond))
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}
