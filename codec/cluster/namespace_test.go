package cluster_test

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	compute "github.com/lfhy/compactfs/codec/cluster"
)

func TestRemoteCompressionPreservesNamespaceAndVersion(t *testing.T) {
	a := newAuth(t)
	server, h := makeServer(t, a, gzip(t))
	var observed compute.Job
	client := makeClient(t, a, h.URL, func(cfg *compute.Config) {
		cfg.NamespaceID = "opaque-a"
		cfg.Authorize = func(r *http.Request, job compute.Job) error {
			observed = job
			return a.authorize(r, job)
		}
	})
	raw := bytes.Repeat([]byte("scoped compression payload"), 8192)
	_, encoded := encode(t, client, raw)
	// The client can consume the flushed response before completion stats are
	// published. No later HTTP requests are needed; join the handler first.
	h.Close()
	if observed.NamespaceID != "opaque-a" || observed.Version != 2 || client.Stats().RemoteSuccess != 1 || server.Stats().Completed != 1 {
		t.Fatalf("scope lost or hidden CPU fallback: job=%+v stats=%+v", observed, client.Stats())
	}
	decode(t, client, encoded, raw)
	changed := observed
	changed.NamespaceID = "opaque-b"
	if bytes.Equal(compute.JobProof(changed), compute.JobProof(observed)) {
		t.Fatal("job proof omits namespace")
	}
	changed.Version = 1
	if changed.Validate(compute.DefaultMaxChunkBytes) == nil {
		t.Fatal("v1 job accepted a namespace")
	}
	for _, invalid := range []string{"../other", "dot.scope", "scope/other", "空", strings.Repeat("x", 129)} {
		changed = observed
		changed.NamespaceID = invalid
		if changed.Validate(compute.DefaultMaxChunkBytes) == nil {
			t.Fatalf("invalid namespace accepted: %q", invalid)
		}
	}
}
