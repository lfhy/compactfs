package clustercli

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestNamespaceBackupRequiresCurrentStateAndExplicitNewDestination(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, args := range [][]string{
		{"restore", "--backend", t.TempDir()},
		{"create", "--backend-type", "memory", "--cluster-config", "admin.json"},
		{"list", "--backend", t.TempDir(), "--namespace", "a", "--namespace-id", "a"},
		{"list", "--backend", t.TempDir(), "--max-mutation-bytes", "0"},
	} {
		if err := new(namespaceBackupCommand).Init(args...); err == nil {
			t.Fatalf("invalid namespace restore accepted %v", args)
		}
	}
}

func TestNamespaceBackupRPCEnforcesAdminBeforeCapture(t *testing.T) {
	source := &backupCaptureSource{}
	handler := newNamespaceBackupHandler(source, "cluster", nil)
	request := namespaceBackupRequest{clusterBackupRequest: clusterBackupRequest{BackendType: "local", BackendRoot: t.TempDir(), Prefix: "backups", Retention: 2}, Namespace: "team-a"}
	raw, _ := json.Marshal(request)
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"client"}}, "backup.namespace.create", raw); err == nil {
		t.Fatal("non-admin captured namespace")
	}
	if source.calls.Load() != 0 {
		t.Fatal("capture bypassed role gate")
	}
	if _, err := handler(context.Background(), cluster.Principal{Roles: []string{"admin"}}, "backup.namespace.create", raw); err == nil || !strings.Contains(err.Error(), "injected capture failure") {
		t.Fatal("authorized call did not reach coordinated source", err)
	}
	if source.calls.Load() != 1 {
		t.Fatal("coordinated capture repeated")
	}
}
