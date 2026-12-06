package clusterruntime

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestBuildStartedRollbackTargetProofFromCompletionFilesLoadsCanonicalMarkers(t *testing.T) {
	_, intent := startedRollbackTestState()
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-completions-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	first := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), strings.Repeat("1", 64), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	second := startedRollbackTargetCompletion(t, "member-b", strings.Repeat("b", 64), strings.Repeat("2", 64), time.Date(2026, 12, 6, 10, 1, 0, 0, time.UTC))
	firstPath := publishStartedRollbackCompletion(t, root, first.Completion)
	secondPath := publishStartedRollbackCompletion(t, root, second.Completion)
	files := []MigrationStartedRollbackTargetCompletionFile{
		{Directory: secondPath, MemberID: second.MemberID, Identity: second.Identity, StopIntentSHA256: second.StopIntentSHA256},
		{Directory: firstPath, MemberID: first.MemberID, Identity: first.Identity, StopIntentSHA256: first.StopIntentSHA256},
	}
	proof, err := BuildMigrationStartedRollbackTargetProofFromCompletionFiles(intent, "target-a", strings.Repeat("3", 64), files)
	if err != nil {
		t.Fatal(err)
	}
	if proof.Target == nil || len(proof.Target.Members) != 2 || proof.Target.Members[0].MemberID != "member-a" || proof.Target.Members[1].MemberID != "member-b" {
		t.Fatalf("loaded target proof members=%+v", proof.Target)
	}
	if _, err := EncodeMigrationStartedRollbackProof(proof); err != nil {
		t.Fatalf("loaded proof encode: %v", err)
	}
}

func TestLoadMigrationStartedRollbackTargetCompletionsRejectsMissingOrUnsafeMarkers(t *testing.T) {
	_, intent := startedRollbackTestState()
	valid := startedRollbackTargetCompletion(t, "member-a", strings.Repeat("a", 64), strings.Repeat("1", 64), time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC))
	root, err := os.MkdirTemp("/srv/compactfs-xfs/disk4", "compactfs-started-rollback-completions-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	validDirectory := publishStartedRollbackCompletion(t, root, valid.Completion)
	missingDirectory := filepath.Join(root, "missing")
	linkDirectory := filepath.Join(root, "link")
	if err := os.Symlink(validDirectory, linkDirectory); err != nil {
		t.Fatal(err)
	}
	tests := map[string][]MigrationStartedRollbackTargetCompletionFile{
		"empty":   nil,
		"missing": {{Directory: missingDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256}},
		"symlink": {{Directory: linkDirectory, MemberID: valid.MemberID, Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256}},
		"binding": {{Directory: validDirectory, MemberID: "member-b", Identity: valid.Identity, StopIntentSHA256: valid.StopIntentSHA256}},
	}
	for name, files := range tests {
		t.Run(name, func(t *testing.T) {
			if name == "binding" {
				if _, err := BuildMigrationStartedRollbackTargetProofFromCompletionFiles(intent, "target-a", strings.Repeat("3", 64), files); err == nil {
					t.Fatal("marker binding mismatch was accepted")
				} else if !errors.Is(err, ErrMigrationRolloutProof) {
					t.Fatalf("error=%v does not preserve proof classification", err)
				}
				return
			}
			if _, err := LoadMigrationStartedRollbackTargetCompletions(files); err == nil {
				t.Fatal("unsafe or missing completion marker was accepted")
			} else if !errors.Is(err, ErrMigrationRolloutProof) && name != "empty" {
				t.Fatalf("error=%v does not preserve proof classification", err)
			}
		})
	}
}

func publishStartedRollbackCompletion(t *testing.T, root string, completion cm.HashiCorpTargetStopCompletion) string {
	t.Helper()
	directory := filepath.Join(root, completion.MemberID)
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetStopCompletion(directory, completion); err != nil {
		t.Fatal(err)
	}
	return directory
}
