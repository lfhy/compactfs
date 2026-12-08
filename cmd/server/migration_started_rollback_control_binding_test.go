package server

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

// TestResolveControlBoundAuthorityRequiresExactCopiedMembers proves the
// quarantine/End shared helper fails closed on the runtime-to-manifest binding
// before it can dial a stopped or incomplete control set.
func TestResolveControlBoundAuthorityRequiresExactCopiedMembers(t *testing.T) {
	root := t.TempDir()
	manifest := controlManifestFixture(t, root)
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(root, "control-manifest.json")
	if err := os.WriteFile(manifestPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	command := migrationRolloutCommand{startedRollbackControlManifest: manifestPath, timeout: 200 * time.Millisecond}
	runtime := startedRollbackRuntimeDescriptor{
		Members: map[string]startedRollbackMemberDescriptor{
			"node-a": {Endpoint: "http://target-a/v1/control", AdminConfig: filepath.Join(root, "admin.json")},
		},
		ControlMembers: map[string]startedRollbackControlMemberDescriptor{
			"node-a": {Endpoint: "http://control-a/v1/control", AdminConfig: filepath.Join(root, "admin.json"), Directory: filepath.Join(root, "node-a")},
		},
	}
	_, _, err = command.resolveControlBoundAuthority(t.Context(), runtime, clusterruntime.MigrationStartedRollbackProof{}, cm.MigrationOperation{}, cm.HashiCorpTargetManifest{})
	if err == nil || !strings.Contains(err.Error(), "control runtime has 1 members, control manifest has 2") {
		t.Fatalf("control-bound Authority accepted an incomplete copied runtime: %v", err)
	}

	// An extra runtime member must also be rejected even when every manifest
	// member is present: the extra entry would otherwise let an operator point
	// the leader search at a process that was not copied from this proof.
	runtime.ControlMembers["node-b"] = startedRollbackControlMemberDescriptor{
		Endpoint: "http://control-b/v1/control", AdminConfig: filepath.Join(root, "admin.json"), Directory: filepath.Join(root, "node-b"),
	}
	runtime.ControlMembers["node-c"] = startedRollbackControlMemberDescriptor{
		Endpoint: "http://control-c/v1/control", AdminConfig: filepath.Join(root, "admin.json"), Directory: filepath.Join(root, "node-c"),
	}
	_, _, err = command.resolveControlBoundAuthority(t.Context(), runtime, clusterruntime.MigrationStartedRollbackProof{}, cm.MigrationOperation{}, cm.HashiCorpTargetManifest{})
	if err == nil || !strings.Contains(err.Error(), "control runtime has 3 members, control manifest has 2") {
		t.Fatalf("control-bound Authority accepted an extra copied runtime member: %v", err)
	}
}
