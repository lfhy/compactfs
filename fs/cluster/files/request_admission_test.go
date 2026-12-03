package files

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/meta"
)

// These are protocol policy fixtures, not consensus or migration evidence.
// Real authenticated RPCs must reach the policy before any request-side owner.
func TestRequestAdmissionRejectsBeforePrincipalNamespaceWatcherAndOther(t *testing.T) {
	var held atomic.Bool
	held.Store(true)
	var begin, refresh, resolve, other, metadata, gate atomic.Int64
	f := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) {
		cfg.Keys["foreign"] = cluster.Identity{Principal: "foreign", SecretAccessKey: integrationSecret, Roles: []string{"client"}, NamespaceID: "new-namespace"}
		cfg.RequestAdmission = func(context.Context, cluster.Principal, string) error {
			if held.Load() {
				return cluster.Error(cluster.CodeUnavailable, "held policy fixture")
			}
			return nil
		}
		cfg.BeginPrincipal = func(context.Context, cluster.Principal) (func(), error) { begin.Add(1); return func() {}, nil }
		cfg.AuthorizePrincipal = func(context.Context, cluster.Principal) error { refresh.Add(1); return nil }
		cfg.ResolveNamespace = func(context.Context, string) (*Server, error) {
			resolve.Add(1)
			return nil, errors.New("unexpected namespace preparation")
		}
		cfg.Other = func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
			other.Add(1)
			return struct{}{}, nil
		}
		cfg.ReadMetadataChanges = func(context.Context, meta.ChangeCursor, int) (meta.ChangePage, error) {
			metadata.Add(1)
			return meta.ChangePage{}, nil
		}
		cfg.Gate = func(context.Context) error { gate.Add(1); return nil }
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dial := func(key string) *cluster.RPCClient {
		t.Helper()
		c, err := cluster.DialRPC(ctx, f.http.URL+"/v1/control", cluster.RPCClientConfig{ClusterID: "integration", NodeID: "meta", AccessKeyID: key, SecretAccessKey: integrationSecret})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	writer, foreign := dial("writer"), dial("foreign")
	// Saturation makes the negative distinguish policy rejection before watcher
	// allocation from a later failure after the metadata handler has entered.
	f.server.mu.Lock()
	for i := range 64 {
		f.server.metadataWatchers[fmt.Sprintf("occupied-%d", i)] = struct{}{}
	}
	f.server.mu.Unlock()
	for _, tc := range []struct {
		client *cluster.RPCClient
		method string
	}{
		{writer, "volume"}, {foreign, "volume"}, {writer, "metadata.changes"},
		{writer, "authority.revocations.sync"}, {writer, "backup.protect"},
		{writer, "writerlease.acquire"}, {writer, "authority.snapshot.create"},
	} {
		var result any
		err := tc.client.Call(ctx, tc.method, request{Session: "policy-wire"}, &result)
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable || rpcErr.Message != "held policy fixture" {
			t.Fatalf("%s did not fail at initial policy: result=%#v err=%v", tc.method, result, err)
		}
	}
	f.server.mu.Lock()
	watchers, sessions := len(f.server.metadataWatchers), len(f.server.sessions)
	clear(f.server.metadataWatchers)
	f.server.mu.Unlock()
	if watchers != 64 || sessions != 0 || begin.Load()+refresh.Load()+resolve.Load()+other.Load()+metadata.Load()+gate.Load() != 0 {
		t.Fatalf("held request crossed boundary: watchers=%d sessions=%d begin=%d refresh=%d resolve=%d other=%d metadata=%d gate=%d", watchers, sessions, begin.Load(), refresh.Load(), resolve.Load(), other.Load(), metadata.Load(), gate.Load())
	}
	held.Store(false)
	var result reply
	if err := writer.Call(ctx, "volume", request{Session: "policy-wire"}, &result); err != nil || result.Volume == nil || gate.Load() == 0 || begin.Load() == 0 || refresh.Load() == 0 {
		t.Fatalf("released request lost original admission: reply=%+v err=%v gate=%d begin=%d refresh=%d", result, err, gate.Load(), begin.Load(), refresh.Load())
	}
}

func TestRequestAdmissionHTTPTransferAndHealth(t *testing.T) {
	var held atomic.Bool
	var begin, refresh, gate atomic.Int64
	f := newIntegrationFixtureConfigured(t, t.TempDir(), false, 64<<10, func(cfg *ServerConfig) {
		cfg.RequestAdmission = func(context.Context, cluster.Principal, string) error {
			if held.Load() {
				return cluster.Error(cluster.CodeUnavailable, "held policy fixture")
			}
			return nil
		}
		cfg.BeginPrincipal = func(context.Context, cluster.Principal) (func(), error) { begin.Add(1); return func() {}, nil }
		cfg.AuthorizePrincipal = func(context.Context, cluster.Principal) error { refresh.Add(1); return nil }
		cfg.Gate = func(context.Context) error { gate.Add(1); return nil }
	})
	c := f.dial("writer", nil)
	ctx := t.Context()
	data, err := c.CreateData(ctx, 1, "held-transfer", 0)
	if err != nil {
		t.Fatal(err)
	}
	file := data.(*File)
	payload := []byte("released policy retains the original transfer")
	p := epochWritePlan(t, ctx, file, payload)
	beforeBegin, beforeRefresh, beforeGate := begin.Load(), refresh.Load(), gate.Load()
	held.Store(true)
	request := func() *http.Request {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, http.MethodPut, f.http.URL+"/v1/files/"+p.ID, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		if err := cluster.SignRequest(r, p.Credentials, cluster.RequestScope{TargetNodeID: p.NodeID, Operation: p.Operation, Object: p.Object, RequestID: "serving-policy-transfer"}); err != nil {
			t.Fatal(err)
		}
		return r
	}
	response, err := f.http.Client().Do(request())
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable || begin.Load() != beforeBegin || refresh.Load() != beforeRefresh || gate.Load() != beforeGate {
		t.Fatalf("held transfer crossed principal/quorum admission: status=%d begin=%d/%d refresh=%d/%d gate=%d/%d", response.StatusCode, begin.Load(), beforeBegin, refresh.Load(), beforeRefresh, gate.Load(), beforeGate)
	}
	health, err := f.http.Client().Get(f.http.URL + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = health.Body.Close()
	if health.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("held Files health=%d", health.StatusCode)
	}
	if got, err := f.storage.GetAttr(ctx, file.Inode()); err != nil || got.Size != 0 {
		t.Fatalf("held transfer changed file: %+v err=%v", got, err)
	}
	held.Store(false)
	response, err = f.http.Client().Do(request())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, response.Body)
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK || begin.Load() <= beforeBegin || refresh.Load() <= beforeRefresh || gate.Load() <= beforeGate {
		t.Fatalf("released transfer missed original admission: status=%d begin=%d refresh=%d gate=%d", response.StatusCode, begin.Load(), refresh.Load(), gate.Load())
	}
	got := make([]byte, len(payload))
	if n, err := file.ReadAt(ctx, got, 0); n != len(payload) || (err != nil && !errors.Is(err, io.EOF)) || !bytes.Equal(got, payload) {
		t.Fatalf("released transfer readback n=%d data=%q err=%v", n, got, err)
	}
}
