package server

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestMigrationMemberCaptureCLIRequiresOriginalLeaderEvidence(t *testing.T) {
	args := []string{"migration-fence", "capture-member", "--config=", "--cluster-config", "admin.json", "--service", "meta", "--server", "http://127.0.0.1:1", "--request-file", "fixed-metadata.json", "--image-file", "original.bin", "--leader-evidence-file", "original-leader.json", "--evidence-file", "member.json"}
	var c Command
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if c.migrationFence == nil || c.migrationFence.action != "capture-member" || c.migrationFence.leaderEvidenceFile != "original-leader.json" {
		t.Fatal("member capture CLI not registered")
	}
	for _, flag := range []string{"--request-file", "--image-file", "--leader-evidence-file"} {
		altered := append([]string(nil), args...)
		for i, v := range altered {
			if v == flag {
				altered[i+1] = ""
			}
		}
		if err := new(Command).Init(altered...); err == nil {
			t.Fatalf("missing %s accepted", flag)
		}
	}
	// A mismatched scoped rollout must reject before opening local inputs or dialing.
	t.Setenv(migrationRolloutAuthorityServiceEnv, "auth")
	var out bytes.Buffer
	if err := c.migrationFence.run(t.Context(), &out); err == nil || !strings.Contains(err.Error(), "must match rollout") {
		t.Fatalf("scope not rejected first: %v", err)
	}
	if out.Len() != 0 {
		t.Fatal("rejected scope emitted evidence")
	}
}

func TestMigrationMemberCaptureMetadataAndLeaderInputsRejectBeforeDial(t *testing.T) {
	root := t.TempDir()
	metadata := filepath.Join(root, "metadata.json")
	missing := filepath.Join(root, "never-open.bin")
	for name, raw := range map[string]string{
		"unknown":          `{"version":1,"base":{"authority_service":"meta"},"extra":true}`,
		"nested-duplicate": `{"version":1,"base":{"authority_service":"meta","authority_service":"meta"}}`,
		"trailing":         `{"version":1,"base":{"authority_service":"meta"}} {}`,
		"null":             `null`,
		"wrong-service":    `{"version":1,"base":{"authority_service":"auth"}}`,
		"inline-image":     `{"version":1,"base":{"authority_service":"meta","source_image":"eA=="}}`,
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(metadata, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := readMemberStateCaptureRequest(t.Context(), metadata, missing, missing, "meta"); err == nil || errors.Is(err, os.ErrNotExist) {
				t.Fatalf("metadata not rejected before image/leader read: %v", err)
			}
		})
	}
	call, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := readMemberStateCaptureRequest(call, missing, missing, missing, "meta"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := os.WriteFile(metadata, []byte(`{"version":1,"base":{"authority_service":"meta"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	leader := filepath.Join(root, "leader.json")
	if err := os.WriteFile(leader, []byte(`{}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{leader, filepath.Join(root, "linked-leader.json")} {
		if path != leader {
			if err := os.Symlink(leader, path); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := readMemberStateCaptureRequest(t.Context(), metadata, missing, path, "meta"); err == nil || errors.Is(err, os.ErrNotExist) {
			t.Fatalf("invalid/symlink leader was not rejected before image: %v", err)
		}
	}
	large := filepath.Join(root, "oversize-leader.json")
	file, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(authority.MaxProductInitializationCaptureJSONBytes + 1); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := readMemberStateCaptureRequest(t.Context(), metadata, missing, large, "meta"); err == nil || !strings.Contains(err.Error(), "bounded") {
		t.Fatalf("leader bound not enforced: %v", err)
	}
}
