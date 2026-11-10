package clusterruntime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"github.com/lfhy/compactfs/conf"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
)

// Advertise resolves a service address and rejects an unadvertised wildcard listener.
func Advertise(addr net.Addr, advertise string) (string, error) {
	if advertise != "" {
		return GatewayURL(advertise)
	}
	host, _, err := net.SplitHostPort(addr.String())
	if err != nil {
		return "", err
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		return "", errors.New("wildcard listener requires --advertise")
	}
	return "http://" + addr.String(), nil
}

// GatewayURL normalizes a gateway address, defaulting its scheme to HTTP.
func GatewayURL(address string) (string, error) {
	if !strings.Contains(address, "://") {
		address = "http://" + address
	}
	return conf.NormalizeBaseURL(address, false)
}

// RegisterGateway renews a fixed service lease until its joined stop function is called.
func RegisterGateway(parent context.Context, gateway, key string, registration clustergateway.Registration) func() {
	if gateway == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			call, stop := context.WithTimeout(ctx, 3*time.Second)
			_, err := clustergateway.Register(call, gateway, registration, key)
			stop()
			if err != nil && ctx.Err() == nil {
				fmt.Fprintf(os.Stderr, "compactfs gateway registration retry service=%s: %v\n", registration.ID, err)
			}
			timer := time.NewTimer(3 * time.Second)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

// GatewayDefault selects the configured gateway or the local default.
func GatewayDefault(o conf.GatewayOptions) string {
	if o.Gateway != "" {
		return o.Gateway
	}
	return conf.DefaultGatewayURL
}
