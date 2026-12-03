package server

import (
	"testing"
)

func TestMigrationRolloutCLIAuthorityServiceEvidencePaths(t *testing.T) {
	for _, scope := range []string{"", "meta", "auth"} {
		args := migrationRolloutCLIArgs(t, `["/bin/true"]`)
		if scope != "" {
			args = append(args, "--authority-service", scope)
			for i := 0; i+1 < len(args); i++ {
				if scope == "meta" && args[i] == "--auth-quiesce-evidence" || scope == "auth" && args[i] == "--meta-quiesce-evidence" {
					args[i+1] = ""
				}
			}
		}
		var c Command
		if err := c.Init(args...); err != nil {
			t.Fatalf("scope=%q valid args: %v", scope, err)
		}
		if c.migrationRollout.authorityService != scope {
			t.Fatalf("CLI lost scope %q", scope)
		}
		if scope != "" {
			bad := append(append([]string(nil), args...), "--meta-quiesce-evidence", "both-meta", "--auth-quiesce-evidence", "both-auth")
			var rejected Command
			if err := rejected.Init(bad...); err == nil {
				t.Fatalf("scope %q accepted unused evidence", scope)
			}
		}
	}
	args := append(migrationRolloutCLIArgs(t, `["/bin/true"]`), "--authority-service", "other")
	var c Command
	if err := c.Init(args...); err == nil {
		t.Fatal("unknown Authority service accepted")
	}
}
