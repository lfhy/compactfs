package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func readMetaAuditEvents(t *testing.T, path string) []metaAuditEvent {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	events := make([]metaAuditEvent, 0, len(lines))
	for _, line := range lines {
		if line == "" {
			continue
		}
		var event metaAuditEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("parse audit line %q: %v", line, err)
		}
		events = append(events, event)
	}
	return events
}

func TestMetaAuditHandlerWritesSyncedIntentBeforeAdminMutation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin-audit.jsonl")
	logger, err := openMetaAuditLogger(path, "meta-1")
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	raw := json.RawMessage(`{"plan":{"revision":3}}`)
	var nextCalled atomic.Bool
	next := func(_ context.Context, _ cluster.Principal, _ string, _ json.RawMessage) (any, error) {
		events := readMetaAuditEvents(t, path)
		if len(events) != 1 || events[0].Phase != "begin" || events[0].Outcome != "allowed" {
			t.Fatalf("next handler observed audit events %+v, want one synced begin", events)
		}
		nextCalled.Store(true)
		return "ok", nil
	}
	handler := newMetaAuditHandler(logger, next)
	result, err := handler(context.Background(), cluster.Principal{ID: "operator-b", Roles: []string{"admin", "auditor"}}, "authority.membership.plan", raw)
	if err != nil || result != "ok" {
		t.Fatalf("result=%v err=%v", result, err)
	}
	if !nextCalled.Load() {
		t.Fatal("admin handler was not called")
	}
	events := readMetaAuditEvents(t, path)
	if len(events) != 2 {
		t.Fatalf("audit events=%d want 2: %+v", len(events), events)
	}
	digest := sha256.Sum256(raw)
	wantSHA := hex.EncodeToString(digest[:])
	if events[0].RequestSHA256 != wantSHA || events[1].RequestSHA256 != wantSHA {
		t.Fatalf("request digests=%q/%q want %q", events[0].RequestSHA256, events[1].RequestSHA256, wantSHA)
	}
	if events[1].Phase != "end" || events[1].Outcome != "ok" || events[1].Principal != "operator-b" || events[1].Node != "meta-1" {
		t.Fatalf("unexpected end event: %+v", events[1])
	}
	if strings.Join(events[1].Roles, ",") != "admin,auditor" {
		t.Fatalf("roles=%v want sorted admin,auditor", events[1].Roles)
	}
	if strings.Contains(string(mustReadFile(t, path)), "PRIVATE KEY") {
		t.Fatal("audit log leaked raw request material")
	}
}

func TestMetaAuditHandlerRejectsBeforeMutationWhenIntentWriteFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin-audit.jsonl")
	logger, err := openMetaAuditLogger(path, "meta-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := logger.Close(); err != nil {
		t.Fatal(err)
	}
	var called atomic.Bool
	next := func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called.Store(true)
		return nil, nil
	}
	_, err = newMetaAuditHandler(logger, next)(context.Background(), cluster.Principal{ID: "admin", Roles: []string{"admin"}}, "authority.membership.remove", json.RawMessage(`{"id":"meta-3"}`))
	if err == nil || !strings.Contains(err.Error(), "audit log intent append failed") {
		t.Fatalf("err=%v want intent append refusal", err)
	}
	if called.Load() {
		t.Fatal("handler ran after failed intent audit")
	}
}

func TestMetaAuditHandlerReportsUnprovenResultAppendFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin-audit.jsonl")
	logger, err := openMetaAuditLogger(path, "meta-1")
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	next := func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		if err := logger.Close(); err != nil {
			t.Fatal(err)
		}
		return nil, cluster.Error(cluster.CodeConflict, "injected")
	}
	_, err = newMetaAuditHandler(logger, next)(context.Background(), cluster.Principal{ID: "admin", Roles: []string{"admin"}}, "authority.migration.fence.begin", json.RawMessage(`{}`))
	if err == nil || !strings.Contains(err.Error(), "audit log result append failed") {
		t.Fatalf("err=%v want result append uncertainty", err)
	}
	events := readMetaAuditEvents(t, path)
	if len(events) != 1 || events[0].Phase != "begin" {
		t.Fatalf("events=%+v want one begin intent", events)
	}
}

func TestMetaAuditHandlerSkipsNonAuditedMethodsAndRecordsDeniedAttempts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "admin-audit.jsonl")
	logger, err := openMetaAuditLogger(path, "meta-1")
	if err != nil {
		t.Fatal(err)
	}
	defer logger.Close()
	next := func(_ context.Context, principal cluster.Principal, method string, _ json.RawMessage) (any, error) {
		if method == "node.heartbeat" {
			return "beat", nil
		}
		if len(principal.Roles) == 0 || principal.Roles[0] != "admin" {
			return nil, cluster.Error(cluster.CodePermissionDenied, "admin required")
		}
		return "ok", nil
	}
	handler := newMetaAuditHandler(logger, next)
	if _, err := handler(context.Background(), cluster.Principal{ID: "data-1", Roles: []string{"data"}}, "node.heartbeat", nil); err != nil {
		t.Fatal(err)
	}
	if events := readMetaAuditEvents(t, path); len(events) != 0 {
		t.Fatalf("non-audited heartbeat wrote events: %+v", events)
	}
	if _, err := handler(context.Background(), cluster.Principal{ID: "reader", Roles: []string{"client"}}, "authority.membership.plan", json.RawMessage(`{}`)); err == nil {
		t.Fatal("non-admin membership plan unexpectedly succeeded")
	}
	events := readMetaAuditEvents(t, path)
	if len(events) != 2 || events[1].Outcome != "error" || events[1].Code != cluster.CodePermissionDenied || events[1].Principal != "reader" {
		t.Fatalf("denied attempt events=%+v", events)
	}
	for _, method := range []string{"authority.membership.config", "authority.serving_drain.status", cm.MethodServingDrainStatusQuorum, "node.register"} {
		if metaAuditMethod(method) {
			t.Fatalf("read-only method %s unexpectedly audited", method)
		}
	}
	for _, method := range []string{"authority.membership.certificate", cm.MethodDeletionFenceEnd, cm.MethodServingDrainBegin, cm.MethodSnapshotCreate, cm.MethodRaftWALCompaction, "writerlease.revoke"} {
		if !metaAuditMethod(method) {
			t.Fatalf("mutating method %s is not audited", method)
		}
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
