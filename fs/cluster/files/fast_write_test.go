package files

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

type fastWriteCounter struct {
	base atomic.Int64
	fast atomic.Int64
}

func (c *fastWriteCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == "/v1/files/write" {
		c.fast.Add(1)
	} else {
		c.base.Add(1)
	}
	return http.DefaultTransport.RoundTrip(r)
}

func TestFastLocalWriteUsesOneAuthenticatedBodyRoundTrip(t *testing.T) {
	f := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) {
		cfg.ConcurrentWrites = true
		cfg.FastLocalWrite = true
	})
	counter := new(fastWriteCounter)
	client := f.dial("writer", &http.Client{Transport: counter})
	if !client.HasFastLocalWrite() {
		t.Fatal("local fast-write capability was not negotiated")
	}
	file, err := client.CreateData(context.Background(), 1, "fast", 0)
	if err != nil {
		t.Fatal(err)
	}
	baseBeforeWrite := counter.base.Load()
	want := bytes.Repeat([]byte("fast local write\n"), 4096)
	if n, err := file.WriteAt(context.Background(), want, 0); err != nil || n != len(want) {
		t.Fatalf("write n=%d err=%v", n, err)
	}
	if got := counter.fast.Load(); got != 1 {
		t.Fatalf("fast body requests=%d want 1", got)
	}
	if got := counter.base.Load() - baseBeforeWrite; got != 0 {
		t.Fatalf("control HTTP requests during fast write=%d want zero", got)
	}
	readback := make([]byte, len(want))
	if n, err := file.ReadAt(context.Background(), readback, 0); err != nil || n != len(want) || !bytes.Equal(readback, want) {
		t.Fatalf("readback n=%d err=%v equal=%t", n, err, bytes.Equal(readback, want))
	}
	if err := file.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFastLocalWriteRejectsTamperedSession(t *testing.T) {
	f := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) {
		cfg.ConcurrentWrites = true
		cfg.FastLocalWrite = true
	})
	client := f.dial("writer", nil)
	file, err := client.CreateData(context.Background(), 1, "fast-stale", 0)
	if err != nil {
		t.Fatal(err)
	}
	fast := file.(*File)
	body := []byte("tamper")
	req, err := http.NewRequest(http.MethodPost, f.http.URL+"/v1/files/write", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	client.connectionMu.RLock()
	node, session := client.info.NodeID, client.session
	client.connectionMu.RUnlock()
	if err := cluster.SignIdentityRequest(req, client.config.AccessKeyID, client.config.SecretAccessKey, cluster.IdentityWriteScope{TargetNodeID: node, Operation: fastLocalWriteOperation, Session: session, Handle: fast.id, Offset: 0, Object: cluster.ObjectScope{ID: fast.id, Size: int64(len(body)), Hash: chunk.Hash(body)}, RequestID: "tamper"}); err != nil {
		t.Fatal(err)
	}
	req.Header.Set(cluster.HeaderSession, strings.Repeat("x", 32))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("tampered session status=%d want %d", resp.StatusCode, http.StatusForbidden)
	}
	makeRequest := func() *http.Request {
		req, err := http.NewRequest(http.MethodPost, f.http.URL+"/v1/files/write", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if err := cluster.SignIdentityRequest(req, client.config.AccessKeyID, client.config.SecretAccessKey, cluster.IdentityWriteScope{TargetNodeID: node, Operation: fastLocalWriteOperation, Session: session, Handle: fast.id, Offset: 0, Object: cluster.ObjectScope{ID: fast.id, Size: int64(len(body)), Hash: chunk.Hash(body)}, RequestID: "one-shot"}); err != nil {
			t.Fatal(err)
		}
		return req
	}
	first, err := http.DefaultClient.Do(makeRequest())
	if err != nil {
		t.Fatal(err)
	}
	_ = first.Body.Close()
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first fast write status=%d want %d", first.StatusCode, http.StatusOK)
	}
	second, err := http.DefaultClient.Do(makeRequest())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Body.Close()
	if second.StatusCode != http.StatusConflict {
		t.Fatalf("replayed fast write status=%d want %d", second.StatusCode, http.StatusConflict)
	}
}
