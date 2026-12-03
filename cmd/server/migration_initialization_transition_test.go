package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationInitializationTransitionCLIRequiresFixedInputsAndScope(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		for _, action := range []string{"capture-init-transition", "capture-member-transition"} {
			t.Run(service+"/"+action, func(t *testing.T) {
				args := []string{"migration-fence", action, "--config=", "--cluster-config", "admin.json", "--service", service, "--server", "http://127.0.0.1:1", "--request-file", "fixed.json", "--image-file", "original.bin", "--evidence-file", "joint.json"}
				required := []string{"--request-file", "--image-file"}
				if action == "capture-member-transition" {
					args = append(args, "--leader-evidence-file", "whole-joint-leader.json")
					required = append(required, "--leader-evidence-file")
				}
				var c Command
				if err := c.Init(args...); err != nil {
					t.Fatal(err)
				}
				if c.migrationFence == nil || c.migrationFence.action != action || c.migrationFence.service != service {
					t.Fatal("transition CLI not registered")
				}
				for _, flag := range required {
					altered := append([]string(nil), args...)
					for i, arg := range altered {
						if arg == flag {
							altered[i+1] = ""
						}
					}
					if err := new(Command).Init(altered...); err == nil {
						t.Fatalf("missing %s accepted", flag)
					}
				}
				other := "auth"
				if service == "auth" {
					other = "meta"
				}
				t.Setenv(migrationRolloutAuthorityServiceEnv, other)
				var out bytes.Buffer
				if err := c.migrationFence.run(t.Context(), &out); err == nil || !strings.Contains(err.Error(), "must match rollout") {
					t.Fatalf("scope did not reject before opening missing inputs: %v", err)
				}
				if out.Len() != 0 {
					t.Fatal("scope failure emitted evidence")
				}
			})
		}
	}
}

func TestMigrationInitializationTransitionNeverFallsBackToLegacyRPC(t *testing.T) {
	const secret = "transition-test-secret-0000000000"
	for _, service := range []string{"meta", "auth"} {
		for _, member := range []bool{false, true} {
			action, method := "capture-init-transition", authority.MethodMigrationCaptureInitTransition
			if member {
				action, method = "capture-member-transition", authority.MethodMigrationCaptureMemberInitTransition
			}
			t.Run(service+"/"+action, func(t *testing.T) {
				var calls atomic.Int64
				rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: "cluster", NodeID: service, Keys: map[string]cluster.Identity{"ak": {Principal: "operator", SecretAccessKey: secret, Roles: []string{"admin"}}}, Handler: func(_ context.Context, p cluster.Principal, got string, _ json.RawMessage) (any, error) {
					calls.Add(1)
					if p.ID != "operator" || got != method {
						return nil, cluster.Error(cluster.CodeConflict, "unexpected principal or fallback")
					}
					return nil, cluster.Error(cluster.CodeNotFound, "unsupported exact transition method")
				}})
				if err != nil {
					t.Fatal(err)
				}
				httpServer := httptest.NewServer(rpc)
				t.Cleanup(func() { _ = rpc.Close(context.Background()); httpServer.Close() })
				client, err := cluster.DialRPC(t.Context(), httpServer.URL, cluster.RPCClientConfig{ClusterID: "cluster", NodeID: service, AccessKeyID: "ak", SecretAccessKey: secret, PingInterval: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				evidence := filepath.Join(t.TempDir(), "never-published.json")
				c := migrationFenceCommand{action: action, service: service, evidenceFile: evidence}
				var out bytes.Buffer
				// An unknown exact method must terminate before decoding a response or
				// publishing evidence; this server intentionally offers no legacy proof.
				if member {
					err = c.runCaptureMember(t.Context(), client, json.RawMessage(`{}`), &out)
				} else {
					err = c.runCaptureInitialization(t.Context(), client, json.RawMessage(`{}`), &out)
				}
				var remote *cluster.RPCError
				if !errors.As(err, &remote) || remote.Code != cluster.CodeNotFound {
					t.Fatalf("unknown method not returned: %v", err)
				}
				if calls.Load() != 1 || out.Len() != 0 {
					t.Fatalf("fallback/evidence: calls=%d bytes=%d", calls.Load(), out.Len())
				}
				if _, err := os.Lstat(evidence); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("rejected method published evidence: %v", err)
				}
			})
		}
	}
}
