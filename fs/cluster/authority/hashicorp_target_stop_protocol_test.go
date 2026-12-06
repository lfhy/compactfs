package authority

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestHashiCorpTargetStopHandlerAcceptsExactIntentOnly(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	dir := newHashiCorpTargetStopIntentTestDir(t)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatal(err)
	}
	digest, err := HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := NewHashiCorpTargetStopRequest(HashiCorpTargetStopIntentPath(dir), digest, "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	handler := HashiCorpTargetStopHandler(HashiCorpTargetStopIntentPath(dir), "node-a")
	value, err := handler(context.Background(), cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, MethodHashiCorpTargetStop, raw)
	if err != nil {
		t.Fatal(err)
	}
	accepted, ok := value.(HashiCorpTargetStopAccepted)
	if !ok {
		t.Fatalf("accepted type=%T value=%v", value, value)
	}
	if err := ValidateHashiCorpTargetStopAccepted(accepted, request); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name      string
		principal cluster.Principal
		edit      func(*HashiCorpTargetStopRequest)
		code      string
	}{
		{name: "caller", principal: cluster.Principal{ID: "other", Roles: []string{"admin"}}, code: cluster.CodePermissionDenied},
		{name: "digest", principal: cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, edit: func(r *HashiCorpTargetStopRequest) { r.IntentSHA256 = strings.Repeat("d", 64) }, code: cluster.CodeConflict},
		{name: "member", principal: cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, edit: func(r *HashiCorpTargetStopRequest) { r.MemberID = "node-b" }, code: cluster.CodeInvalidArgument},
		{name: "non-admin", principal: cluster.Principal{ID: "operator-a", Roles: []string{"client"}}, code: cluster.CodePermissionDenied},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := request
			if tc.edit != nil {
				tc.edit(&candidate)
			}
			body, err := json.Marshal(candidate)
			if err != nil {
				t.Fatal(err)
			}
			_, err = handler(context.Background(), tc.principal, MethodHashiCorpTargetStop, body)
			var rpcErr *cluster.RPCError
			if !errors.As(err, &rpcErr) || rpcErr.Code != tc.code {
				t.Fatalf("err=%v want code=%s", err, tc.code)
			}
		})
	}
}

func TestHashiCorpTargetStopHandlerCallbackRunsAfterAcceptanceAndCanRejectQueue(t *testing.T) {
	target := hashicorpTargetStopIntentTestTarget(t)
	dir := newHashiCorpTargetStopIntentTestDir(t)
	intent, err := BuildHashiCorpTargetStopIntent(target, strings.Repeat("b", 32), strings.Repeat("c", 64), "node-a", time.Date(2026, 12, 6, 9, 5, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	if err := PublishHashiCorpTargetStopIntent(dir, intent); err != nil {
		t.Fatal(err)
	}
	digest, err := HashiCorpTargetStopIntentSHA256(intent)
	if err != nil {
		t.Fatal(err)
	}
	request, err := NewHashiCorpTargetStopRequest(HashiCorpTargetStopIntentPath(dir), digest, "node-a", "operator-a")
	if err != nil {
		t.Fatal(err)
	}
	called := false
	handler := HashiCorpTargetStopHandlerWithCallback(HashiCorpTargetStopIntentPath(dir), "node-a", func(got HashiCorpTargetStopRequest) error {
		called = true
		if got != request {
			t.Fatalf("callback request=%+v want=%+v", got, request)
		}
		return nil
	})
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	value, err := handler(context.Background(), cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, MethodHashiCorpTargetStop, raw)
	if err != nil || !called {
		t.Fatalf("accepted callback value=%v err=%v called=%t", value, err, called)
	}
	if _, ok := value.(HashiCorpTargetStopAccepted); !ok {
		t.Fatalf("accepted value type=%T", value)
	}
	reject := HashiCorpTargetStopHandlerWithCallback(HashiCorpTargetStopIntentPath(dir), "node-a", func(HashiCorpTargetStopRequest) error { return errors.New("queue full") })
	if _, err := reject(context.Background(), cluster.Principal{ID: "operator-a", Roles: []string{"admin"}}, MethodHashiCorpTargetStop, raw); err == nil {
		t.Fatal("callback rejection unexpectedly accepted")
	} else {
		var rpcErr *cluster.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != cluster.CodeUnavailable {
			t.Fatalf("callback rejection err=%v", err)
		}
	}
}

func TestNewHashiCorpTargetStopHandlerValidatesBindingBeforeAssembly(t *testing.T) {
	dir := newHashiCorpTargetStopIntentTestDir(t)
	path := HashiCorpTargetStopIntentPath(dir)
	called := false
	handler, err := NewHashiCorpTargetStopHandler(path, "node-a", func(HashiCorpTargetStopRequest) error {
		called = true
		return nil
	})
	if err != nil || handler == nil {
		t.Fatalf("construct target stop handler: handler=%v err=%v", handler, err)
	}
	if _, err := NewHashiCorpTargetStopHandler(path+"/../"+filepath.Base(dir)+"/intent.json", "node-a", nil); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("noncanonical intent path err=%v", err)
	}
	if _, err := NewHashiCorpTargetStopHandler(path, " node-a", nil); !errors.Is(err, ErrMigrationMismatch) {
		t.Fatalf("invalid member binding err=%v", err)
	}
	if called {
		t.Fatal("constructor invoked callback")
	}
}

func TestHashiCorpTargetStopRequestRejectsRelativeOrNonCanonicalPath(t *testing.T) {
	for _, path := range []string{"relative/intent.json", "/srv/compactfs-xfs/disk4/../disk4/intent.json", ""} {
		if _, err := NewHashiCorpTargetStopRequest(path, strings.Repeat("a", 64), "node-a", "operator-a"); !errors.Is(err, ErrMigrationMismatch) {
			t.Fatalf("path %q err=%v", path, err)
		}
	}
}
