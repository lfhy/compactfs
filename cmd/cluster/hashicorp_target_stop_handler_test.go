package clusterruntime

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestBuildHashiCorpTargetStopHandlerRequiresCanonicalDirectory(t *testing.T) {
	callback := func(cm.HashiCorpTargetStopRequest) error { return nil }
	if _, err := BuildHashiCorpTargetStopHandler("relative-target", "node-a", nil, callback); !errors.Is(err, cm.ErrMigrationMismatch) {
		t.Fatalf("relative intent directory err=%v", err)
	}
	dir := filepath.Join("/srv/compactfs-xfs/disk4", "target-stop-handler-test")
	handler, err := BuildHashiCorpTargetStopHandler(dir, "node-a", nil, callback)
	if err != nil || handler == nil {
		t.Fatalf("build callback handler=%v err=%v", handler, err)
	}
}

func TestBuildHashiCorpTargetStopHandlerDirectRouteTakesPrecedence(t *testing.T) {
	want := errors.New("direct")
	called := false
	direct := func(context.Context, cluster.Principal, string, json.RawMessage) (any, error) {
		called = true
		return nil, want
	}
	handler, err := BuildHashiCorpTargetStopHandler("relative-target", "node-a", direct, func(cm.HashiCorpTargetStopRequest) error {
		t.Fatal("callback was assembled despite direct route")
		return nil
	})
	if err != nil || handler == nil {
		t.Fatalf("direct handler=%v err=%v", handler, err)
	}
	_, err = handler(context.Background(), cluster.Principal{}, cm.MethodHashiCorpTargetStop, nil)
	if !called || !errors.Is(err, want) {
		t.Fatalf("direct route called=%t err=%v", called, err)
	}
}
