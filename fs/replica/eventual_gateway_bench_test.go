package replica

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clustergateway "github.com/lfhy/compactfs/fs/cluster/gateway"
	"github.com/lfhy/compactfs/fs/meta"
)

// BenchmarkEventualReplicationGateway compares the same durable event path
// through the receiver's direct HTTP endpoint and one local Gateway reverse
// proxy. Both variants keep the sender/receiver HMAC WebSocket RPC and disk
// sync barriers in the timed window. The proxy is loopback only; this is a
// routing overhead baseline, not a physical-network or TLS measurement.
func BenchmarkEventualReplicationGateway(b *testing.B) {
	for _, payloadSize := range []int{256, 4096, 65536} {
		for _, viaGateway := range []bool{false, true} {
			name := fmt.Sprintf("%s/%d", map[bool]string{false: "direct", true: "gateway"}[viaGateway], payloadSize)
			b.Run(name, func(b *testing.B) {
				fixture := newEventualPerfFixture(b, meta.EngineNative)
				endpoint := fixture.server.URL
				var gateway *clustergateway.Gateway
				var gatewayHTTP *httptest.Server
				if viaGateway {
					var err error
					gatewayHTTP = httptest.NewUnstartedServer(nil)
					advertise := "http://" + gatewayHTTP.Listener.Addr().String()
					gateway, err = clustergateway.New(clustergateway.Config{Advertise: advertise, ClusterID: "eventual-benchmark"})
					if err != nil {
						gatewayHTTP.Close()
						b.Fatal(err)
					}
					gatewayHTTP.Config.Handler = gateway
					gatewayHTTP.Start()
					if gatewayHTTP.URL != advertise {
						gateway.Close()
						gatewayHTTP.Close()
						b.Fatalf("gateway address=%q; want %q", gatewayHTTP.URL, advertise)
					}
					if _, err := gateway.Register(clustergateway.Registration{ID: "meta-b", Kind: "meta", Role: "leader", Epoch: 1, Term: 1, Endpoint: fixture.server.URL, ClusterID: "eventual-benchmark"}); err != nil {
						gateway.Close()
						gatewayHTTP.Close()
						b.Fatal(err)
					}
					endpoint = gatewayHTTP.URL
					b.Cleanup(func() {
						_ = gateway.Close()
						gatewayHTTP.Close()
					})
				}
				sender, err := NewEventualSender(EventualSenderConfig{
					Outbox: fixture.outbox, Home: fixture.config, ReplicaID: "replica-b", Endpoint: endpoint,
					RPC:     cluster.RPCClientConfig{ClusterID: "eventual-benchmark", NodeID: "meta-b", AccessKeyID: "source", SecretAccessKey: eventualTestSecret},
					Timeout: 5 * time.Second, RetryInterval: time.Millisecond,
				})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = sender.Close() })
				payload := make([]byte, payloadSize)
				for i := 0; i < 4; i++ {
					if err := fixture.append(payload); err != nil {
						b.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						b.Fatalf("warmup progress=%t error=%v", progress, err)
					}
				}
				b.ReportAllocs()
				b.SetBytes(int64(payloadSize))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := fixture.append(payload); err != nil {
						b.Fatal(err)
					}
					if progress, err := sender.ReplicateOnce(context.Background()); err != nil || !progress {
						b.Fatalf("progress=%t error=%v", progress, err)
					}
				}
				b.StopTimer()
				fixture.verify(b, payload, uint64(b.N+4))
				if seconds := b.Elapsed().Seconds(); seconds > 0 {
					b.ReportMetric(float64(b.N)/seconds, "events/s")
					b.ReportMetric(float64(b.N*payloadSize)/seconds, "payload-bytes/s")
				}
			})
		}
	}
}
